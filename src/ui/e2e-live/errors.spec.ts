import { expect, test } from "./fixtures";

test("errors view resolves to exception groups or an empty result", async ({
  page,
  liveEnv,
}) => {
  await page.goto(
    `/errors?tenant=${liveEnv.tenant}&dataset=${liveEnv.dataset}`,
  );
  // The producer samples failures, so a short run can have no exceptions.
  await expect(
    page
      .locator('table.errors-table[aria-busy="false"]')
      .or(page.getByText("No exceptions in this range")),
  ).toBeVisible({ timeout: 15_000 });
});
