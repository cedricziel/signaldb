import { randomBytes } from "node:crypto";

import { TENANT_API_KEY } from "./env";
import { expect, test } from "./fixtures";

const resource = {
  attributes: [
    { key: "service.name", value: { stringValue: "checkout-profiler" } },
  ],
};

function profileExport(
  traceId: Buffer,
  spanId: Buffer,
  profileId: string,
  now: number,
) {
  // Dictionary index zero is the null entry in OTLP profiles.
  return {
    dictionary: {
      stringTable: [
        "",
        "cpu",
        "nanoseconds",
        "priceCart",
        "alloc",
        "bytes",
        "allocateCart",
      ],
      functionTable: [0, 3, 6].map((nameStrindex) => ({
        nameStrindex,
        systemNameStrindex: nameStrindex,
        filenameStrindex: 0,
        startLine: 0,
      })),
      locationTable: [0, 1, 2].map((functionIndex) => ({
        mappingIndex: 0,
        address: 0,
        attributeIndices: [],
        lines: functionIndex ? [{ functionIndex, line: 1, column: 0 }] : [],
      })),
      stackTable: [
        { locationIndices: [] },
        { locationIndices: [1] },
        { locationIndices: [2] },
      ],
      linkTable: [
        { traceId: [], spanId: [] },
        { traceId: [...traceId], spanId: [...spanId] },
      ],
      mappingTable: [],
      attributeTable: [],
    },
    resourceProfiles: [
      {
        resource,
        schemaUrl: "",
        scopeProfiles: [
          {
            schemaUrl: "",
            profiles: [1, 2].map((index) => ({
              profileId:
                index === 1 ? profileId : randomBytes(16).toString("hex"),
              sampleType: {
                typeStrindex: index === 1 ? 1 : 4,
                unitStrindex: index === 1 ? 2 : 5,
              },
              samples: [
                {
                  stackIndex: index,
                  values: [42],
                  linkIndex: index === 1 ? 1 : 0,
                  attributeIndices: [],
                  timestampsUnixNano: [],
                },
              ],
              timeUnixNano: now,
              durationNano: 1000000,
              period: 0,
              attributeIndices: [],
              droppedAttributesCount: 0,
              originalPayload: [],
              originalPayloadFormat: "",
            })),
          },
        ],
      },
    ],
  };
}

test("a trace links to the sampled profile and its flamegraph", async ({
  page,
  liveEnv,
}) => {
  const headers = {
    authorization: `Bearer ${TENANT_API_KEY}`,
    "x-tenant-id": liveEnv.tenant,
    "x-dataset-id": liveEnv.dataset,
  };
  const traceId = randomBytes(16);
  const spanId = randomBytes(8);
  const profileId = randomBytes(16).toString("hex");
  const now = Date.now() * 1_000_000;
  const trace = await page.request.post("http://127.0.0.1:4318/v1/traces", {
    headers,
    data: {
      resourceSpans: [
        {
          resource,
          scopeSpans: [
            {
              spans: [
                {
                  traceId: traceId.toString("hex"),
                  spanId: spanId.toString("hex"),
                  name: "checkout",
                  startTimeUnixNano: String(now),
                  endTimeUnixNano: String(now + 1_000_000),
                },
              ],
            },
          ],
        },
      ],
    },
  });
  await expect(trace).toBeOK();

  const profile = await page.request.post(
    "http://127.0.0.1:4318/v1development/profiles",
    {
      headers,
      data: profileExport(traceId, spanId, profileId, now),
    },
  );
  await expect(profile).toBeOK();
  await expect
    .poll(
      async () => {
        const response = await page.request.get(
          `/api/profiles/trace/${traceId.toString("hex")}`,
          { headers },
        );
        await expect(response).toBeOK();
        return (await response.json()).map(
          (p: { profileID: string }) => p.profileID,
        );
      },
      { timeout: 20_000 },
    )
    .toEqual([profileId]);

  await page.goto(
    `/profiles?tenant=${liveEnv.tenant}&dataset=${liveEnv.dataset}`,
  );
  const picker = page.getByRole("combobox", { name: "Profile type" });
  const frames = page.getByRole("group", { name: "Flame graph frames" });
  await picker.selectOption("alloc:bytes");
  await expect(
    frames.getByRole("button", { name: "allocateCart" }),
  ).toBeVisible();
  await picker.selectOption("cpu:nanoseconds");
  await expect(frames.getByRole("button", { name: "priceCart" })).toBeVisible();
  await expect(
    frames.getByRole("button", { name: "allocateCart" }),
  ).toHaveCount(0);
});
