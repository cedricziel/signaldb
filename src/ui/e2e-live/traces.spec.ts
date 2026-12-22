import { expect, test } from "./fixtures";

test("a trace group opens the selected trace waterfall", async ({
  page,
  liveEnv,
}) => {
  await page.goto(
    `/traces?tenant=${liveEnv.tenant}&dataset=${liveEnv.dataset}`,
  );
  const firstGroup = page.getByRole("row").nth(1).getByRole("button").first();
  await firstGroup.click({ timeout: 15_000 });
  const trace = page.getByRole("cell", { name: /^[0-9a-f]{32}$/i }).first();
  const id = await trace.innerText({ timeout: 15_000 });
  await trace.click();
  await expect(page.locator(".trace-head .trace-id")).toHaveText(id);
  await expect(
    page.getByRole("group", { name: "Spans" }).getByRole("button").first(),
  ).toBeVisible();
});
