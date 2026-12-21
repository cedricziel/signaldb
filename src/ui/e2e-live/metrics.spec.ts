import { expect, test } from "./fixtures";

test("metric picker lists names discovered from seeded data", async ({
  page,
  liveEnv,
}) => {
  await page.goto(
    `/metrics?tenant=${liveEnv.tenant}&dataset=${liveEnv.dataset}`,
  );
  await page.getByRole("combobox", { name: "Metric", exact: true }).click();
  const suggestions = page.getByRole("listbox", {
    name: "Metric name suggestions",
  });
  await expect(suggestions.getByRole("option").first()).toBeVisible({
    timeout: 15_000,
  });
});
