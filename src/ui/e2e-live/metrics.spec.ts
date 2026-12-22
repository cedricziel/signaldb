import { expect, test } from "./fixtures";

test("metric builder charts a seeded gauge", async ({ page, liveEnv }) => {
  await page.goto(
    `/metrics?tenant=${liveEnv.tenant}&dataset=${liveEnv.dataset}`,
  );
  await page.getByRole("combobox", { name: "Metric", exact: true }).click();
  await page
    .getByRole("option", { name: /^system\.cpu\.utilization$/ })
    .first()
    .click();
  await page.getByRole("button", { name: "Run", exact: true }).click();
  await expect(
    page.getByTestId("metrics-chart").locator("canvas"),
  ).toBeVisible();
  await expect(
    page.getByRole("list", { name: "Series" }).getByRole("listitem").first(),
  ).toBeVisible();
});
