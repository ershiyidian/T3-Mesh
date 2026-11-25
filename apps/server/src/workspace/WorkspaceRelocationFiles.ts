import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

export class WorkspaceRelocationFileError extends Schema.TaggedError<WorkspaceRelocationFileError>()(
  "WorkspaceRelocationFileError",
  { source: Schema.String, destination: Schema.String, cause: Schema.Defect() },
) {
  override get message(): string {
    return "Could not safely move the automatic workspace directory.";
  }
}

const isWorkspaceRelocationFileError = Schema.is(WorkspaceRelocationFileError);

export class WorkspaceRelocationFiles extends Context.Service<
  WorkspaceRelocationFiles,
  {
    readonly reserve: (input: {
      readonly baseDir: string;
      readonly source: string;
    }) => Effect.Effect<
      {
        readonly destination: string;
        readonly sourceDevice: string;
        readonly sourceInode: string;
      },
      WorkspaceRelocationFileError
    >;
    readonly move: (input: {
      readonly baseDir: string;
      readonly source: string;
      readonly destination: string;
      readonly sourceDevice: string;
      readonly sourceInode: string;
    }) => Effect.Effect<"moved" | "already-moved", WorkspaceRelocationFileError>;
  }
>()("t3/workspace/WorkspaceRelocationFiles") {}

const make = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const lstat = (target: string) =>
    fs.lstat(target).pipe(
      Effect.asSome,
      Effect.catchReason("PlatformError", "NotFound", () => Effect.succeedNone),
    );

  const inspectContents = Effect.fn("WorkspaceRelocationFiles.inspectContents")(function* (
    source: string,
    destination: string,
  ) {
    const pending = [source];
    while (pending.length > 0) {
      const directory = pending.pop()!;
      for (const entry of yield* fs.readDirectoryEntries(directory)) {
        const target = path.join(directory, entry.name);
        const type = entry.type === "Unknown" ? (yield* fs.lstat(target)).type : entry.type;
        if (entry.name === ".git") {
          if (type !== "Directory")
            return yield* new WorkspaceRelocationFileError({
              source,
              destination,
              cause: "The directory contains a linked Git worktree.",
            });
          const worktrees = path.join(target, "worktrees");
          const info = yield* lstat(worktrees);
          if (
            Option.isSome(info) &&
            (info.value.type !== "Directory" || (yield* fs.readDirectory(worktrees)).length > 0)
          )
            return yield* new WorkspaceRelocationFileError({
              source,
              destination,
              cause: "The repository has linked Git worktrees.",
            });
          continue;
        }
        if (type === "Directory") pending.push(target);
        else if (type !== "File")
          return yield* new WorkspaceRelocationFileError({
            source,
            destination,
            cause: "The directory contains a symbolic link or special file.",
          });
      }
    }
  });

  const reserve: WorkspaceRelocationFiles["Service"]["reserve"] = Effect.fn(
    "WorkspaceRelocationFiles.reserve",
  )(
    function* (input) {
      const source = path.resolve(input.source);
      const root = path.resolve(input.baseDir, "auto-projects");
      const scratch = path.resolve(input.baseDir, "scratch");
      const normalize = (value: string) => (path.sep === "\\" ? value.toLowerCase() : value);
      const invalid = (cause: string) =>
        new WorkspaceRelocationFileError({ source, destination: root, cause });
      if (
        !path.isAbsolute(input.source) ||
        ![normalize(scratch), normalize(root)].includes(normalize(path.dirname(source))) ||
        (normalize(path.dirname(source)) === normalize(root) &&
          path.basename(source).startsWith(".runtime-"))
      )
        return yield* invalid("The source is not a managed temporary directory.");
      const sourceInfo = yield* fs.lstat(source);
      if (
        sourceInfo.type !== "Directory" ||
        Option.isNone(sourceInfo.ino) ||
        sourceInfo.ino.value === 0n
      )
        return yield* invalid("The source directory has no reliable filesystem identity.");
      const gitEntry = yield* lstat(path.join(source, ".git"));
      if (Option.isSome(gitEntry) && gitEntry.value.type !== "Directory")
        return yield* invalid("The source is a linked Git worktree.");
      yield* inspectContents(source, root);
      yield* fs.makeDirectory(root, { recursive: true });
      const rootInfo = yield* fs.lstat(root);
      if (rootInfo.type !== "Directory" || rootInfo.dev !== sourceInfo.dev)
        return yield* invalid("The destination is not a directory on the same filesystem.");
      const parent = yield* fs.makeTempDirectory({ directory: root, prefix: ".runtime-" });
      return {
        destination: path.join(parent, "workspace"),
        sourceDevice: String(sourceInfo.dev),
        sourceInode: String(sourceInfo.ino.value),
      };
    },
    (effect, input) =>
      effect.pipe(
        Effect.mapError((cause) =>
          isWorkspaceRelocationFileError(cause)
            ? cause
            : new WorkspaceRelocationFileError({
                source: input.source,
                destination: input.baseDir,
                cause,
              }),
        ),
      ),
  );

  const move: WorkspaceRelocationFiles["Service"]["move"] = Effect.fn(
    "WorkspaceRelocationFiles.move",
  )(
    function* (input) {
      const invalid = (cause: string) =>
        new WorkspaceRelocationFileError({
          source: input.source,
          destination: input.destination,
          cause,
        });
      const normalize = (value: string) => {
        const resolved = path.resolve(value);
        return path.sep === "\\" ? resolved.toLowerCase() : resolved;
      };
      const source = path.resolve(input.source);
      const destination = path.resolve(input.destination);
      const root = path.resolve(input.baseDir, "auto-projects");
      const scratch = path.resolve(input.baseDir, "scratch");
      const parent = path.dirname(destination);
      const parentName = path.basename(parent);
      if (
        !path.isAbsolute(input.source) ||
        !path.isAbsolute(input.destination) ||
        ![normalize(scratch), normalize(root)].includes(normalize(path.dirname(source))) ||
        (normalize(path.dirname(source)) === normalize(root) &&
          path.basename(source).startsWith(".runtime-")) ||
        normalize(path.dirname(parent)) !== normalize(root) ||
        !parentName.startsWith(".runtime-") ||
        parentName.length <= ".runtime-".length ||
        path.basename(destination) !== "workspace"
      )
        return yield* invalid("The source or destination is not a managed relocation path.");

      const parentInfo = yield* fs.lstat(parent);
      if (parentInfo.type !== "Directory")
        return yield* invalid("The destination parent is not a directory.");
      const [sourceInfo, destinationInfo] = yield* Effect.all([lstat(source), lstat(destination)]);
      const matchesIdentity = (info: FileSystem.File.Info) =>
        info.type === "Directory" &&
        String(info.dev) === input.sourceDevice &&
        Option.isSome(info.ino) &&
        String(info.ino.value) === input.sourceInode;
      if (Option.isSome(sourceInfo) && Option.isNone(destinationInfo)) {
        if (!matchesIdentity(sourceInfo.value))
          return yield* invalid("The source directory changed.");
        if (sourceInfo.value.dev !== parentInfo.dev)
          return yield* invalid("The directories are on different filesystems.");
        const [realSource, realParent] = yield* Effect.all([
          fs.realPath(source),
          fs.realPath(parent),
        ]);
        const contains = (root: string, target: string) => {
          const relative = path.relative(normalize(root), normalize(target));
          return (
            relative === "" ||
            (!path.isAbsolute(relative) &&
              relative !== ".." &&
              !relative.startsWith(`..${path.sep}`))
          );
        };
        if (contains(realSource, realParent) || contains(realParent, realSource))
          return yield* invalid("The source and destination overlap.");
        yield* inspectContents(source, destination);
        if ((yield* fs.readDirectory(parent)).length !== 0)
          return yield* invalid("The reserved destination is not empty.");
        yield* fs.rename(source, destination);
        if (!matchesIdentity(yield* fs.lstat(destination)))
          return yield* invalid("The moved directory identity changed.");
        return "moved" as const;
      }
      if (
        Option.isNone(sourceInfo) &&
        Option.isSome(destinationInfo) &&
        matchesIdentity(destinationInfo.value)
      )
        return "already-moved" as const;
      return yield* invalid("The source and destination do not match the recorded move.");
    },
    (effect, input) =>
      effect.pipe(
        Effect.mapError((cause) =>
          isWorkspaceRelocationFileError(cause)
            ? cause
            : new WorkspaceRelocationFileError({
                source: input.source,
                destination: input.destination,
                cause,
              }),
        ),
      ),
  );

  return WorkspaceRelocationFiles.of({ reserve, move });
});

export const layer = Layer.effect(WorkspaceRelocationFiles, make);
