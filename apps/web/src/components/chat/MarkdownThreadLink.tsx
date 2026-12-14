import type { EnvironmentId } from "@t3tools/contracts";
import { useGT, useMessages } from "gt-react";
import {
  formatHostedThreadLink,
  guessThreadLinkRef,
  threadLinkCandidates,
  type ThreadLink,
} from "@t3tools/shared/threadLinks";
import { unknownThreadLinkLabel } from "@t3tools/shared/threadLinksCopy";

import { configuredHostedAppUrl } from "../../hostedPairing";
import { useThreadRefs, useThreadShell } from "../../state/entities";
import { useEnvironmentIdentities } from "../../state/environments";
import { useMeshThreadAliasResolution } from "../../state/mesh";
import { orchestrationEnvironment } from "../../state/orchestration";
import { useEnvironmentQuery } from "../../state/query";
import { UnresolvedChip } from "../contextChipParts";
import { ThreadContextChip } from "../ThreadContextChip";

/** `label` is the link's written text; an autolink has none. */
export function MarkdownThreadLink(props: {
  readonly environmentId: EnvironmentId;
  readonly link: ThreadLink;
  readonly label: string | null;
}) {
  const gt = useGT();
  const messages = useMessages();
  const aliasResolution = useMeshThreadAliasResolution();
  const candidates = threadLinkCandidates(
    props.link,
    props.environmentId,
    aliasResolution.resolveAlias,
  );
  const writtenRef = candidates[0]!;
  const writer = aliasResolution.resolveWriterRef(writtenRef);
  const written = useThreadShell(writer);
  // A linked machine's threads are reachable only through its server, not from this client.
  const reachable = useEnvironmentIdentities().some(
    (environment) => environment.environmentId === writer?.environmentId,
  );
  const lookup = useEnvironmentQuery(
    written === null && reachable && writer
      ? orchestrationEnvironment.threadLinkMetadata({
          environmentId: writer.environmentId,
          input: {
            threadIds: candidates.flatMap((ref) => {
              const owner = aliasResolution.resolveWriterRef(ref);
              return owner?.environmentId === writer.environmentId ? [owner.threadId] : [];
            }),
          },
        })
      : null,
  );
  const settled = lookup.isSuccess && !lookup.isPending;
  const target =
    written !== null
      ? { ref: writtenRef, metadata: written }
      : (candidates.flatMap((ref) => {
          const owner = aliasResolution.resolveWriterRef(ref);
          const metadata =
            owner && owner.environmentId === writer?.environmentId
              ? lookup.data?.[owner.threadId]
              : null;
          return metadata ? [{ ref, metadata }] : [];
        })[0] ?? null);
  const missing = target === null && (settled || !reachable);
  const guess = missing && props.link.environmentId === null;
  const refs = useThreadRefs(guess);
  const remoteRef = guess
    ? guessThreadLinkRef(
        props.link,
        [...refs, ...aliasResolution.knownLinkRefs].filter(
          (ref) => ref.environmentId !== writtenRef.environmentId,
        ),
        aliasResolution.resolveAlias,
      )
    : null;
  const remote = useThreadShell(remoteRef && aliasResolution.resolveWriterRef(remoteRef));
  const resolved = target ?? (remoteRef && remote ? { ref: remoteRef, metadata: remote } : null);
  if (missing && resolved === null) {
    const unknown = unknownThreadLinkLabel(props.link, props.environmentId, messages);
    return <UnresolvedChip label={props.label ?? unknown} tooltip={unknown} />;
  }
  const ref = resolved?.ref ?? writtenRef;
  const title = resolved?.metadata.title.trim() || props.label || gt("Thread");
  return (
    <ThreadContextChip
      record={{ ...ref, title }}
      projectId={resolved?.metadata.projectId ?? null}
      copyMarkdown={formatHostedThreadLink(ref, title, configuredHostedAppUrl())}
    />
  );
}
