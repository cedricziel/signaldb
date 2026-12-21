import { expect, test } from "./fixtures";

test("query view runs a query against seeded traces", async ({
  page,
  liveEnv,
}) => {
  await page.goto(`/query?tenant=${liveEnv.tenant}&dataset=${liveEnv.dataset}`);
  await page.getByRole("combobox", { name: "source" }).selectOption("traces");
  await page.getByRole("button", { name: "Run", exact: true }).click();
  await expect(
    page.getByTestId("ir-view-list").getByRole("cell").first(),
  ).toBeVisible({
    timeout: 15_000,
  });
});
