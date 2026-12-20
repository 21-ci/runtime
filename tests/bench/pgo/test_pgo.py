import http.server
import threading
import subprocess
import unittest
from pathlib import Path

import compare
import workload

ROOT = Path(__file__).resolve().parents[3]


def pgo(*args, env=None):
    import os
    return subprocess.run([str(ROOT / "scripts/pgo.sh"), "--dry-run", *args], capture_output=True, text=True,
                          env={**os.environ, **(env or {})}, cwd=ROOT)


class WorkloadTests(unittest.TestCase):
    def test_plan_covers_http_storage_scheduler_and_mixed(self):
        phases = {p.name: p for p in workload.plan()}
        self.assertEqual(list(phases), ["http-wasm", "http-deno", "storage", "scheduler", "mixed"])
        self.assertTrue(any("sqltodo" in p for p in phases["storage"].paths))
        self.assertGreaterEqual(len(phases["scheduler"].paths), 32)  # many services, not one hot one
        every = {p for n, ph in phases.items() if n != "mixed" for p in ph.paths}
        self.assertEqual(set(phases["mixed"].paths), every)

    def test_data_service_template_is_fully_substituted(self):
        src = workload.render_data_service((ROOT / "tests/bench/svc/data.ts").read_text(), "rw", "sql+kv+blob")
        self.assertNotIn("__MODE__", src)
        self.assertNotIn("__STORES__", src)
        self.assertIn('"rw"', src)

    def test_node_config_moves_every_listener_and_data_dir(self):
        text = (ROOT / "bench/rt.toml").read_text()
        out = workload.node_config(text, "/tmp/x", workload.BASE_PORT + 100)
        self.assertIn('data_dir = "/tmp/x"', out)
        self.assertIn("127.0.0.1:18180", out)
        self.assertIn("127.0.0.1:19190", out)
        self.assertNotIn("127.0.0.1:18080", out)

    def test_summary_percentiles(self):
        s = workload.summarize([i / 1000 for i in range(1, 101)], 2.0, 3)
        self.assertEqual((s["requests"], s["errors"], s["rps"], s["p50_ms"], s["p99_ms"]), (100, 3, 50.0, 51.0, 100.0))

    def test_compare_reports_relative_change(self):
        a = {"label": "base", "phases": {"p": {"rps": 100, "p99_ms": 10, "errors": 0, "requests": 5}}}
        b = {"label": "pgo", "phases": {"p": {"rps": 120, "p99_ms": 8, "errors": 0, "requests": 5}}}
        self.assertEqual(compare.compare(a, [b]), [{"label": "pgo", "phase": "p", "rps_pct": 20.0, "p99_pct": -20.0, "errors": 0}])


class StrictTests(unittest.TestCase):
    def test_non_200_responses_are_errors(self):
        class H(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self):
                code = 200 if self.path == "/ok" else 404
                self.send_response(code)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *a):
                pass

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        res = workload.drive("127.0.0.1", srv.server_address[1], ["/nope"], 2, budget=3)
        self.assertEqual((res["requests"], res["errors"]), (0, 3))
        with self.assertRaises(SystemExit):
            workload.check_phase("x", res)
        mixed = workload.drive("127.0.0.1", srv.server_address[1], ["/ok", "/nope"], 1, budget=4)
        self.assertEqual(mixed["errors"], 2)
        with self.assertRaises(SystemExit):
            workload.check_phase("x", mixed)

    def test_compare_rejects_errorful_or_empty_results(self):
        ok = {"label": "a", "phases": {"p": {"rps": 1, "p99_ms": 1, "errors": 0, "requests": 5}}}
        bad = {"label": "b", "phases": {"p": {"rps": 1, "p99_ms": 1, "errors": 1, "requests": 5}}}
        empty = {"label": "c", "phases": {"p": {"rps": 0, "p99_ms": 0, "errors": 0, "requests": 0}}}
        for other in (bad, empty):
            with self.assertRaises(ValueError):
                compare.compare(ok, [other])
            with self.assertRaises(ValueError):
                compare.compare(other, [ok])


class TrainingSafetyTests(unittest.TestCase):
    def test_only_completed_unchanged_training_can_merge_and_optimize(self):
        import os
        import shutil
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            for directory in ("scripts", "tests/bench/pgo", "target/pgo-instr/release", "target/pgo/raw", "bin"):
                (root / directory).mkdir(parents=True)
            shutil.copy2(ROOT / "scripts/pgo.sh", root / "scripts/pgo.sh")
            for name in ("bench/rt.toml", "tests/bench/svc/data.ts", "sample/deno/hello/main.ts",
                         "sample/deno/sql-todo/main.ts", "fixtures/wasm/out/hello.wasm", "Cargo.lock"):
                fixture = root / name
                fixture.parent.mkdir(parents=True, exist_ok=True)
                fixture.write_text("receipt fixture")
            binary = root / "target/pgo-instr/release/rt"
            binary.write_text("#!/bin/sh\n")
            binary.chmod(0o755)
            (root / "tests/bench/pgo/workload.py").write_text(
                "import os, pathlib, sys\n"
                "out = pathlib.Path(sys.argv[sys.argv.index('--out') + 1])\n"
                "if not os.environ.get('EMPTY_TRAIN'): (out / 'trained.profraw').write_text('training')\n"
                "sys.exit(int(os.environ.get('FAIL_TRAIN', '0')))\n")
            tool = root / "bin/profdata"
            tool.write_text('#!/bin/sh\nprintf merged > "$4"\n')
            tool.chmod(0o755)
            cargo = root / "bin/cargo"
            cargo.write_text('#!/bin/sh\nexit "${FAIL_PERF:-0}"\n')
            cargo.chmod(0o755)
            env = {**os.environ, "LLVM_PROFDATA": str(tool), "PATH": f"{root / 'bin'}:{os.environ['PATH']}",
                   "PGO_DIR": str(root / "target/pgo"), "PGO_PERF_TESTS": "0",
                   "RUSTFLAGS": "", "CARGO_ENCODED_RUSTFLAGS": ""}
            def invoke(command, **extra):
                return subprocess.run([str(root / "scripts/pgo.sh"), command], cwd=root,
                                      env={**env, **extra}, capture_output=True, text=True)
            def refused(command):
                result = invoke(command)
                self.assertNotEqual(result.returncode, 0, result.stdout)
            raw = root / "target/pgo/raw"
            (raw / "build.profraw").write_text("build only")
            refused("merge")
            self.assertNotEqual(invoke("train", FAIL_TRAIN="1").returncode, 0)
            refused("merge")
            self.assertNotEqual(invoke("train", EMPTY_TRAIN="1").returncode, 0)
            refused("merge")
            self.assertNotEqual(invoke("train", PGO_PERF_TESTS="1", FAIL_PERF="1").returncode, 0)
            refused("merge")
            self.assertEqual(invoke("train").returncode, 0)
            self.assertFalse((raw / "build.profraw").exists())
            self.assertEqual(invoke("merge").returncode, 0)
            self.assertEqual(invoke("optimize").returncode, 0)
            (raw / "trained.profraw").write_text("changed")
            refused("merge")
            refused("optimize")
            self.assertEqual(invoke("train").returncode, 0)
            refused("optimize")
            self.assertEqual(invoke("merge").returncode, 0)
            binary.write_text("changed executable")
            refused("merge")
            refused("optimize")
            self.assertEqual(invoke("train").returncode, 0)
            self.assertEqual(invoke("merge").returncode, 0)
            fixture = root / "bench/rt.toml"
            fixture.write_text("changed configuration")
            refused("merge")
            refused("optimize")
            self.assertEqual(invoke("train").returncode, 0)
            self.assertEqual(invoke("merge").returncode, 0)
            (root / "target/pgo/merged.profdata").write_text("replaced")
            refused("optimize")
            self.assertNotEqual(invoke("train", FAIL_TRAIN="1").returncode, 0)
            refused("optimize")


class ScriptTests(unittest.TestCase):
    def test_instrument_uses_profile_generate_in_separate_target(self):
        r = pgo("instrument")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("-Cprofile-generate=", r.stdout)
        self.assertIn("--target-dir target/pgo-instr", r.stdout)

    def test_optimize_uses_profile_use_and_no_cpu_flag(self):
        r = pgo("optimize")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("-Cprofile-use=", r.stdout)
        self.assertNotIn("target-cpu", r.stdout)
        self.assertNotIn("LTO", r.stdout)

    def test_release_refuses_target_cpu(self):
        for cmd in ("instrument", "optimize"):
            r = pgo(cmd, env={"RUSTFLAGS": "-Ctarget-cpu=native"})
            self.assertNotEqual(r.returncode, 0, cmd)
            self.assertIn("portable", r.stderr)

    def test_release_refuses_encoded_rustflags_override(self):
        for cmd in ("instrument", "optimize", "eval"):
            args = (cmd, "base", "pgo") if cmd == "eval" else (cmd,)
            r = pgo(*args, env={"CARGO_ENCODED_RUSTFLAGS": "-Copt-level=1"})
            self.assertNotEqual(r.returncode, 0, cmd)
            self.assertIn("CARGO_ENCODED_RUSTFLAGS", r.stderr)

    def test_eval_prunes_only_script_owned_variant_dirs(self):
        r = pgo("eval", "base", "pgo", "pgo-fatlto")
        self.assertEqual(r.returncode, 0, r.stderr)
        pruned = [l for l in r.stdout.splitlines() if l.startswith("+ rm -rf")]
        self.assertEqual(len(pruned), 2)
        for l in pruned:
            self.assertRegex(l, r"^\+ rm -rf target/pgo-eval\.[A-Za-z0-9]+$")
        self.assertNotIn("target/pgo-use\n", "\n".join(pruned) + "\n")

    def test_unsafe_variant_names_rejected_before_any_work(self):
        for bad in ("cpu=../../x", "cpu=a/b", "pgo-cpu=..", "cpu=", "cpu=a b", "cpu=.x", "pgo-cpu=a;b", "cpu=-x"):
            r = pgo("eval", "base", bad)
            self.assertNotEqual(r.returncode, 0, bad)
            self.assertNotIn("== build", r.stdout, bad)
            self.assertNotIn("rm -rf", r.stdout, bad)
            self.assertIn("invalid", r.stderr, bad)

    def test_absent_target_dry_run_succeeds_without_creating_it(self):
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            tree = Path(d)
            (tree / "scripts").symlink_to(ROOT / "scripts")
            (tree / "tests").symlink_to(ROOT / "tests")
            r = subprocess.run([str(tree / "scripts/pgo.sh"), "--dry-run", "eval", "base", "pgo"],
                               capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertFalse((tree / "target").exists())

    def test_existing_dirs_never_pruned_and_symlinked_target_refused(self):
        import tempfile, os
        with tempfile.TemporaryDirectory() as d:
            real = Path(d) / "real"
            real.mkdir()
            (real / "keep").write_text("x")
            link = Path(d) / "tree"
            link.mkdir()
            (link / "scripts").symlink_to(ROOT / "scripts")
            (link / "tests").symlink_to(ROOT / "tests")
            (link / "target").symlink_to(real)
            r = subprocess.run([str(link / "scripts/pgo.sh"), "--dry-run", "eval", "base", "pgo"],
                               capture_output=True, text=True)
            self.assertNotEqual(r.returncode, 0)
            self.assertIn("symlink", r.stderr)
            self.assertTrue((real / "keep").exists())

    def test_eval_varies_lto_and_cpu_independently(self):
        r = pgo("eval", "pgo", "pgo-fatlto", "pgo-cpu=x86-64-v3")
        self.assertEqual(r.returncode, 0, r.stderr)
        builds = [l for l in r.stdout.splitlines() if l.startswith("== build")]
        self.assertEqual(len(builds), 3)
        self.assertNotIn("target-cpu", builds[0] + builds[1])
        self.assertIn("-Ctarget-cpu=x86-64-v3", builds[2])
        self.assertIn("target/pgo-eval.", builds[1])


if __name__ == "__main__":
    unittest.main()
