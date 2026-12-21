import { expect, test } from "./fixtures";

test("traces list shows seeded groups and a group can be opened", async ({
  page,
  liveEnv,
}) => {
  await page.goto(
    `/traces?tenant=${liveEnv.tenant}&dataset=${liveEnv.dataset}`,
  );
  const firstGroup = page.getByRole("row").nth(1).getByRole("button").first();
  await firstGroup.click({ timeout: 15_000 });
  await expect(
    page.getByRole("cell", { name: /^[0-9a-f]{32}$/i }).first(),
  ).toBeVisible({ timeout: 15_000 });
});
