import { expect, test } from "./fixtures";

test("the signed-in user filters logs and changes the query range", async ({
  page,
  liveEnv,
}) => {
  const identity = await page.request.get("/api/v1/whoami", {
    headers: { "X-Tenant-ID": liveEnv.tenant },
  });
  await expect(identity).toBeOK();
  expect(await identity.json()).toMatchObject({
    tenant: { id: liveEnv.tenant },
    dataset: liveEnv.dataset,
  });
  await page.goto(`/logs?tenant=${liveEnv.tenant}&dataset=${liveEnv.dataset}`);
  await page.getByLabel("Filter fields").fill("service.name");
  await page.getByRole("button", { name: "service.name", exact: true }).click();
  await page
    .getByTitle(`Add filter service.name = ${liveEnv.seededService}`)
    .click();
  await expect(
    page.getByRole("button", {
      name: `Remove filter service.name = ${liveEnv.seededService}`,
    }),
  ).toBeVisible();
  await Promise.all([
    page.waitForResponse(async (res) => {
      if (!res.url().endsWith("/api/v1/query") || !res.ok()) return false;
      const { result, window, columns, rows } = await res.json();
      if (
        result !== "rows" ||
        Math.round((window.end_ns - window.start_ns) / 1e6) !== 300_000
      )
        return false;
      const service = columns.findIndex(
        (column: { name: string }) => column.name === "service_name",
      );
      return (
        rows.length > 0 &&
        rows.every((row: unknown[]) => row[service] === liveEnv.seededService)
      );
    }),
    page.getByRole("combobox", { name: "Time range" }).selectOption("300"),
  ]);
  await expect(page.locator(".logrow-svc").first()).toHaveText(
    liveEnv.seededService,
  );
  await expect(
    page
      .getByLabel("Log volume over time by level")
      .getByTestId("svol-seg")
      .first(),
  ).toBeVisible();
});

test("a log opens its own trace waterfall", async ({ page, liveEnv }) => {
  await page.goto(`/logs?tenant=${liveEnv.tenant}&dataset=${liveEnv.dataset}`);
  await page
    .locator(".logrow")
    .filter({ has: page.locator(".logrow-trace") })
    .first()
    .click();
  const link = page.getByRole("button", { name: /^View trace/ });
  const traceId = await page
    .locator(".logdetail")
    .getByText(/^[0-9a-f]{32}$/i)
    .first()
    .innerText();
  await link.click();
  await expect(page.locator(".trace-head .trace-id")).toHaveText(traceId);
  await expect(
    page.getByRole("group", { name: "Spans" }).getByRole("button").first(),
  ).toBeVisible();
});
