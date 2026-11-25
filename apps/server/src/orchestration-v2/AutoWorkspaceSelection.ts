import type { ScopedProjectRef } from "@t3tools/contracts";
import type * as Path from "effect/Path";

export function promotedWorkspace(input: {
  readonly baseDir: string;
  readonly projectRoot: string;
  readonly current: ScopedProjectRef | null | undefined;
  readonly selected: ReadonlyArray<ScopedProjectRef>;
  readonly path: Pick<Path.Path, "resolve" | "join" | "dirname" | "basename" | "sep">;
}): ScopedProjectRef | null | undefined {
  const current = input.current;
  if (current != null) {
    return input.selected.some(
      (ref) => ref.environmentId === current.environmentId && ref.projectId === current.projectId,
    )
      ? current
      : null;
  }
  const normalize = (value: string) => {
    const resolved = input.path.resolve(value);
    return input.path.sep === "\\" ? resolved.toLowerCase() : resolved;
  };
  const root = normalize(input.projectRoot);
  const parent = normalize(input.path.dirname(root));
  const scratch = normalize(input.path.join(input.baseDir, "scratch"));
  const automatic = normalize(input.path.join(input.baseDir, "auto-projects"));
  const runtimeFolder = input.path.basename(parent);
  const nestedRuntime =
    input.path.basename(root) === "workspace" &&
    normalize(input.path.dirname(parent)) === automatic &&
    runtimeFolder.startsWith(".runtime-") &&
    runtimeFolder.length > ".runtime-".length;
  return (root === scratch || parent === scratch || parent === automatic || nestedRuntime) &&
    input.selected.length === 1
    ? input.selected[0]
    : undefined;
}
