// Expose the same PM2 message boundary over the disposable container's stdio.
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
process.send = message => process.stdout.write("ARCHIVER_TEST_IPC " + JSON.stringify(message) + "\n");
process.connected = true;
createInterface({input: process.stdin}).on("line", line => process.emit("message", JSON.parse(line)));
const entry = process.argv[2];
process.argv.splice(1, 2, entry);
await import(pathToFileURL(entry).href);
