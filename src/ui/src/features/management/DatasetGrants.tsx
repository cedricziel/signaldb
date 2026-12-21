const prefix = "dataset:manage:";

export function datasetGrants(data: FormData): `dataset:manage:${string}`[] {
  const names = String(data.get("managedDatasets") ?? "")
    .split(",")
    .map((name) => name.trim())
    .filter(Boolean);
  return [...new Set(names)].map((name) => `${prefix}${name}` as const);
}

export function DatasetGrants({ scopes }: { scopes?: string[] | null }) {
  const names = scopes
    ?.filter((scope) => scope.startsWith(prefix))
    .map((scope) => scope.slice(prefix.length));
  return (
    <label className="dataset-grants">
      Manage datasets by name
      <input
        name="managedDatasets"
        placeholder="staging, preview"
        defaultValue={names?.join(", ")}
        pattern={String.raw`\s*[a-zA-Z0-9_\-]{1,64}(\s*,\s*[a-zA-Z0-9_\-]{1,64})*\s*`}
        title="Enter comma-separated dataset names"
      />
    </label>
  );
}
