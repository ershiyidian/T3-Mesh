import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";
import { render } from "../../../test/render";

vi.mock("./settingsLayout", () => ({
  SettingsRow: ({
    description,
    control,
  }: {
    description: React.ReactNode;
    control: React.ReactNode;
  }) => (
    <div>
      {description}
      {control}
    </div>
  ),
}));
vi.mock("./settingsSearch", () => ({ useSearchableSetting: () => () => ({}) }));
vi.mock("./useScopedSettings", () => ({
  useScopedSettings: (select: (settings: { notificationMode: "notifications" }) => unknown) =>
    select({ notificationMode: "notifications" }),
  useUpdateScopedSettings: () => () => {},
}));

import { NotificationSettings } from "./NotificationSettings";

it("requests permission only after enabling system notifications", async () => {
  using _permission = vi.spyOn(Notification, "permission", "get").mockReturnValue("default");
  using request = vi.spyOn(Notification, "requestPermission").mockResolvedValue("granted");
  await using screen = await render(<NotificationSettings />);
  expect(request).not.toHaveBeenCalled();
  await screen.getByRole("button", { name: "Enable", exact: true }).click();
  expect(request).toHaveBeenCalledOnce();
  await expect
    .element(page.getByRole("button", { name: "Enable", exact: true }))
    .not.toBeInTheDocument();
});
