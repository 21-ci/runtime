// node:os — constants only; there is no host to describe.

export const EOL = "\n";
export const devNull = "/dev/null";
export const constants = { signals: { SIGINT: 2, SIGTERM: 15, SIGKILL: 9 }, errno: {}, priority: {} };
export const platform = () => "linux";
export const type = () => "Linux";
export const arch = () => "x64";
export const endianness = () => "LE";
export const release = () => "";
export const version = () => "";
export const machine = () => "x86_64";
export const hostname = () => "rt";
export const homedir = () => "/";
export const tmpdir = () => "/tmp";
export const cpus = () => [];
export const availableParallelism = () => 1;
export const totalmem = () => 0;
export const freemem = () => 0;
export const uptime = () => performance.now() / 1000;
export const loadavg = () => [0, 0, 0];
export const networkInterfaces = () => ({});
export const userInfo = () => ({ uid: -1, gid: -1, username: "rt", homedir: "/", shell: null });

export default { EOL, devNull, constants, platform, type, arch, endianness, release, version, machine, hostname, homedir, tmpdir, cpus, availableParallelism, totalmem, freemem, uptime, loadavg, networkInterfaces, userInfo };
