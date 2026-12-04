export * from "@t3tools/shared/advertisedEndpoint";

export const environmentEndpointUrl = (httpBaseUrl: string, pathname: string): string => {
  const url = new URL(httpBaseUrl);
  const basePrefix = url.pathname.replace(/\/+$/, "");
  const normalizedPath = pathname.startsWith("/") ? pathname : `/${pathname}`;
  url.pathname =
    basePrefix.length > 0 &&
    normalizedPath !== basePrefix &&
    !normalizedPath.startsWith(`${basePrefix}/`)
      ? `${basePrefix}${normalizedPath}`
      : normalizedPath;
  url.search = "";
  url.hash = "";
  return url.toString();
};
