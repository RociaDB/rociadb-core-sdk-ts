import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { loadRociaPackage } from "../proto.js";

const packageRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");

async function packagedProto(): Promise<string> {
  return readFile(join(packageRoot, "proto", "upstream", "v1", "upstream.proto"), "utf8");
}

test("the packaged protobuf exposes all twenty-three RPCs, GetEdge included", async () => {
  const proto = await packagedProto();
  assert.equal(proto.match(/^\s*rpc\s/gm)?.length, 23);
  assert.match(proto, /^\s*rpc GetEdge\(GetEdgeRequest\) returns \(GetEdgeResponse\);/m);
});

test("the packaged protobuf declares the four services", async () => {
  const proto = await packagedProto();
  const services = proto.match(/^service\s+(\w+)/gm)?.map((line) => line.split(/\s+/)[1]);
  assert.deepEqual(services, ["DocumentService", "GraphService", "FileService", "TenantService"]);
});

test("the packaged protobuf carries the rocia-db 1.0.0 contract", async () => {
  const proto = await packagedProto();
  assert.match(proto, /optional uint32 limit = 1;/);
  assert.equal(proto.match(/repeated string ids = 4;/g)?.length, 3);
  assert.match(proto, /string created_at = 9;\s*string updated_at = 10;/);
});

test("the loaded package exposes every RPC on its generated clients", () => {
  const services = loadRociaPackage().rocia.v1;
  const methods = (service: { service: Record<string, unknown> }): string[] => Object.keys(service.service).sort();
  assert.deepEqual(methods(services.DocumentService), [
    "DeleteDoc",
    "FindByField",
    "GetDoc",
    "ListCollections",
    "ListDoc",
    "PutDoc",
    "QueryDoc",
  ]);
  assert.deepEqual(methods(services.GraphService), [
    "AddEdge",
    "DeleteEdge",
    "GetEdge",
    "GetNode",
    "ListGraphs",
    "ListNodes",
    "NeighborsIn",
    "NeighborsOut",
    "PutNode",
  ]);
  assert.deepEqual(methods(services.FileService), ["Delete", "Download", "ListBuckets", "ListFiles", "Stat", "Upload"]);
  assert.deepEqual(methods(services.TenantService), ["ListTenants"]);
});

test("package.json exposes the raw protobuf types under ./proto, and the build outputs exist", async () => {
  const pkg = JSON.parse(await readFile(join(packageRoot, "package.json"), "utf8")) as {
    version: string;
    exports: Record<string, { types?: string; import?: string }>;
  };
  assert.equal(pkg.version, "2.0.0");
  const proto = pkg.exports["./proto"];
  assert.equal(proto?.types, "./dist/proto.d.ts");
  assert.equal(proto?.import, "./dist/proto.js");
  assert.ok(existsSync(join(packageRoot, "dist", "proto.js")));
  assert.ok(existsSync(join(packageRoot, "dist", "proto.d.ts")));
});
