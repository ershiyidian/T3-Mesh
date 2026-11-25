import { assert, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import * as WorkspaceRelocationFiles from "./WorkspaceRelocationFiles.ts";

const layer = Layer.mergeAll(
  NodeServices.layer,
  WorkspaceRelocationFiles.layer.pipe(Layer.provide(NodeServices.layer)),
);

it.effect("moves a managed directory once and recognizes the same directory after a restart", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const files = yield* WorkspaceRelocationFiles.WorkspaceRelocationFiles;
    const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-relocation-files-" });
    const source = path.join(baseDir, "scratch", "original");
    yield* fs.makeDirectory(source, { recursive: true });
    yield* fs.writeFileString(path.join(source, "keep.txt"), "user data");
    const identity = yield* fs.lstat(source);
    const reserved = yield* files.reserve({ baseDir, source });
    const destination = reserved.destination;
    assert.equal(reserved.sourceDevice, String(identity.dev));
    assert.equal(reserved.sourceInode, String(Option.getOrThrow(identity.ino)));
    const input = {
      baseDir,
      source,
      ...reserved,
    };
    assert.equal(yield* files.move(input), "moved");
    assert.isFalse(yield* fs.exists(source));
    assert.equal(yield* fs.readFileString(path.join(destination, "keep.txt")), "user data");
    assert.equal(yield* files.move(input), "already-moved");
  }).pipe(Effect.scoped, Effect.provide(layer)),
);

it.effect("preserves both directories when the destination or directory identity conflicts", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const files = yield* WorkspaceRelocationFiles.WorkspaceRelocationFiles;
    const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-relocation-conflict-" });
    const source = path.join(baseDir, "scratch", "original");
    const parent = path.join(baseDir, "auto-projects", ".runtime-test");
    const destination = path.join(parent, "workspace");
    yield* fs.makeDirectory(source, { recursive: true });
    yield* fs.makeDirectory(destination, { recursive: true });
    yield* fs.writeFileString(path.join(source, "source.txt"), "source");
    yield* fs.writeFileString(path.join(destination, "other.txt"), "other");
    yield* fs.writeFileString(path.join(source, ".git"), "gitdir: elsewhere");
    yield* Effect.flip(files.reserve({ baseDir, source }));
    assert.equal(yield* fs.readFileString(path.join(source, "source.txt")), "source");
    yield* fs.remove(path.join(source, ".git"));
    const nested = path.join(source, "nested");
    yield* fs.makeDirectory(nested);
    yield* fs.writeFileString(path.join(nested, ".git"), "gitdir: elsewhere");
    yield* Effect.flip(files.reserve({ baseDir, source }));
    assert.equal(yield* fs.readFileString(path.join(source, "source.txt")), "source");
    yield* fs.remove(nested, { recursive: true });
    const identity = yield* fs.lstat(source);
    const input = {
      baseDir,
      source,
      destination,
      sourceDevice: String(identity.dev),
      sourceInode: String(Option.getOrThrow(identity.ino)),
    };
    yield* Effect.flip(files.move(input));
    assert.equal(yield* fs.readFileString(path.join(source, "source.txt")), "source");
    assert.equal(yield* fs.readFileString(path.join(destination, "other.txt")), "other");
    yield* fs.remove(destination, { recursive: true });
    yield* fs.writeFileString(path.join(parent, "stray.txt"), "stray");
    yield* Effect.flip(files.move(input));
    assert.equal(yield* fs.readFileString(path.join(source, "source.txt")), "source");
    assert.equal(yield* fs.readFileString(path.join(parent, "stray.txt")), "stray");
    yield* fs.remove(path.join(parent, "stray.txt"));
    yield* Effect.flip(files.move({ ...input, sourceInode: "0" }));
    assert.equal(yield* fs.readFileString(path.join(source, "source.txt")), "source");
    yield* fs.makeDirectory(destination);
    yield* fs.writeFileString(path.join(destination, "other.txt"), "other");
    yield* fs.remove(source, { recursive: true });
    yield* Effect.flip(files.move(input));
    assert.equal(yield* fs.readFileString(path.join(destination, "other.txt")), "other");
  }).pipe(Effect.scoped, Effect.provide(layer)),
);
