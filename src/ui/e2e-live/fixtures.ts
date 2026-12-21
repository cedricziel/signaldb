// Shared fixture for the live suite: fails the test on any `/api/v1/*`
// response with status >= 400 (this is what would have caught PR #1695 —
// the entity detail page's slowest-traces query IR document naming a
// physical column) and on any uncaught page error.
import { test as base, expect } from "@playwright/test";

import { readLiveEnv, type LiveEnv } from "./env";

export const test = base.extend<{ liveEnv: LiveEnv }>({
  // eslint-disable-next-line no-empty-pattern -- Playwright fixture signature
  liveEnv: async ({}, use) => {
    await use(readLiveEnv());
  },

  page: async ({ page }, use) => {
    const pendingFailures: Promise<string>[] = [];
    const pageErrors: string[] = [];

    page.on("response", (response) => {
      const url = response.url();
      if (!url.includes("/api/v1/")) return;
      if (response.status() < 400) return;
      const request = response.request();
      pendingFailures.push(
        response
          .text()
          .catch(() => "<unreadable>")
          .then(
            (body) =>
              `${request.method()} ${url} -> ${response.status()}\n` +
              `  request body: ${request.postData() ?? ""}\n` +
              `  response body: ${body}`,
          ),
      );
    });

    page.on("pageerror", (error) => {
      pageErrors.push(error.stack ?? error.message);
    });

    await use(page);

    const apiFailures = await Promise.all(pendingFailures);
    expect(
      apiFailures,
      `one or more /api/v1/* requests failed:\n${apiFailures.join("\n\n")}`,
    ).toHaveLength(0);
    expect(
      pageErrors,
      `uncaught page error(s):\n${pageErrors.join("\n\n")}`,
    ).toHaveLength(0);
  },
});

export { expect };
