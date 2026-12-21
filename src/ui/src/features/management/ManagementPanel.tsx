import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { Link } from "react-router";
import {
  createDataset,
  createTenant,
  deleteDataset,
  listApiKeys,
  listMemberships,
  listTables,
  provisionTables,
  removeMembership,
  upsertMembership,
  type ManagedTables,
} from "../../api/management";
import type { WhoamiIdentityResponse } from "../../api/session";
import { QueryError } from "../../components/QueryError";
import { toErrorMessage } from "../../api/http";
import { ConfirmButton } from "../../components/ConfirmButton";
import { Dialog } from "../../components/Dialog";
import { DatasetGrants, datasetGrants } from "./DatasetGrants";
import "./management.css";

/** `ManagedTables["tables"]`'s element type. */
type ManagedTable = ManagedTables["tables"][number];

/** Group the tenant's tables by dataset for the Tables section.
 *
 * Prefers the server's own `datasets` grouping; falls back to grouping the
 * flat `tables` list client-side by each table's `dataset` field when
 * `datasets` is absent (an older cached response shape).
 */
function tablesByDataset(
  data: ManagedTables | undefined,
): { dataset: string; tables: ManagedTable[] }[] {
  if (!data) return [];
  if (data.datasets && data.datasets.length > 0) {
    return data.datasets;
  }
  const groups = new Map<string, ManagedTable[]>();
  for (const table of data.tables) {
    const key = table.dataset ?? "Unknown dataset";
    const existing = groups.get(key);
    if (existing) {
      existing.push(table);
    } else {
      groups.set(key, [table]);
    }
  }
  return Array.from(groups.entries()).map(([dataset, tables]) => ({
    dataset,
    tables,
  }));
}

function activeKeysLabel(n: number): string {
  return `${n} active key${n === 1 ? "" : "s"}`;
}

/** Human-friendly label for a membership's `granted_by` source. */
function grantSourceLabel(grantedBy: string): string {
  return grantedBy === "oidc_mapping" ? "SSO group" : "Local";
}

interface Props {
  who: WhoamiIdentityResponse;
  onClose: () => void;
  onTenantCreated: (tenant: string, dataset: string) => void;
}

export function ManagementPanel({ who, onClose, onTenantCreated }: Props) {
  const tenant = who.tenant.id;
  const client = useQueryClient();
  const [error, setError] = useState<string | null>(null);
  const keys = useQuery({
    queryKey: ["managed-api-keys", tenant],
    queryFn: () => listApiKeys(tenant),
  });
  const memberships = useQuery({
    queryKey: ["managed-memberships", tenant],
    queryFn: () => listMemberships(tenant),
  });
  const tables = useQuery({
    queryKey: ["managed-tables", tenant],
    queryFn: () => listTables(tenant),
  });
  const refresh = () => {
    void client.invalidateQueries({ queryKey: ["managed-api-keys", tenant] });
    void client.invalidateQueries({ queryKey: ["whoami"] });
    void client.invalidateQueries({
      queryKey: ["managed-memberships", tenant],
    });
    void client.invalidateQueries({ queryKey: ["managed-tables", tenant] });
  };
  const datasetMutation = useMutation({
    mutationFn: (name: string) => createDataset(tenant, name),
    onSuccess: refresh,
    onError: (value) => setError(toErrorMessage(value)),
  });
  const provisionMutation = useMutation({
    mutationFn: () => provisionTables(tenant),
    onSuccess: refresh,
    onError: (value) => setError(toErrorMessage(value)),
  });

  return (
    <Dialog label="Manage tenant" onClose={onClose} className="manage-panel">
      <header>
        <div>
          <span className="eyebrow">Administration</span>
          <h2>{tenant}</h2>
        </div>
        <button
          className="btn btn-ghost"
          onClick={onClose}
          aria-label="Close management"
        >
          Close
        </button>
      </header>

      {error && <p className="manage-error error-text" role="alert">{error}</p>}

      <div className="manage-grid">
        <section>
          <h3>Datasets</h3>
          <ul className="compact-list">
            {who.datasets.map((dataset) => (
              <li key={dataset.id}>
                <div>
                  <code>{dataset.id}</code>
                  {dataset.is_default && (
                    <span
                      className="default-dataset-badge"
                      title="The default dataset for this tenant; it can't be deleted."
                    >
                      Default
                    </span>
                  )}
                </div>
                {dataset.is_default ? (
                  <span className="default-dataset-note">Can't be deleted</span>
                ) : (
                  <ConfirmButton
                    label="Delete"
                    prompt={`Delete dataset ${dataset.id}?`}
                    onConfirm={() =>
                      deleteDataset(tenant, dataset.id)
                        .then(refresh)
                        .catch((value) => setError(toErrorMessage(value)))
                    }
                  />
                )}
              </li>
            ))}
          </ul>
          <form
            onSubmit={(event) => {
              event.preventDefault();
              const form = event.currentTarget;
              const name = String(new FormData(form).get("name") ?? "").trim();
              if (name) datasetMutation.mutate(name);
              form.reset();
            }}
          >
            <input name="name" placeholder="new-dataset" required />
            <button className="btn btn-primary" disabled={datasetMutation.isPending}>
              Create dataset
            </button>
          </form>
        </section>

        <section>
          <h3>API keys</h3>
          {keys.data && (
            <p>
              {activeKeysLabel(keys.data.filter((k) => !k.revoked).length)}
            </p>
          )}
          <Link className="btn" to="/api-keys">
            Manage API keys
          </Link>
        </section>
      </div>

      <section className="memberships">
        <h3>Members</h3>
        <ul className="compact-list">
          {(memberships.data ?? []).map((membership) => {
            const isLocal = membership.granted_by === "local";
            return (
              <li key={`${membership.user_id}:${membership.granted_by}`}>
                <div>
                  <strong>{membership.email}</strong>
                  <span>{membership.role}</span>
                  {membership.dataset_grants?.length ? (
                    <span>{membership.dataset_grants.join(", ")}</span>
                  ) : null}
                  <span>{grantSourceLabel(membership.granted_by)}</span>
                </div>
                {membership.user_id !== who.user?.id &&
                  (isLocal ? (
                    <ConfirmButton
                      label="Remove"
                      prompt={`Remove ${membership.email}?`}
                      onConfirm={() =>
                        removeMembership(tenant, membership.user_id)
                          .then(refresh)
                          .catch((value) => setError(toErrorMessage(value)))
                      }
                    />
                  ) : (
                    <span
                      className="grant-badge"
                      title="Managed by the IdP's group mapping; remove it there instead."
                    >
                      Managed by {grantSourceLabel(membership.granted_by)}
                    </span>
                  ))}
              </li>
            );
          })}
        </ul>
        <form
          className="membership-form"
          onSubmit={(event) => {
            event.preventDefault();
            const form = event.currentTarget;
            const data = new FormData(form);
            const grants = datasetGrants(data);
            if (data.has("clearGrants") && grants.length) {
              setError("Enter dataset names or clear the grants, not both.");
              return;
            }
            upsertMembership(tenant, {
              dataset_grants: data.has("clearGrants")
                ? []
                : grants.length
                  ? grants
                  : undefined,
              email: String(data.get("email") ?? "").trim(),
              role: String(data.get("role")) as "admin" | "member" | "viewer",
            })
              .then(() => {
                form.reset();
                refresh();
              })
              .catch((value) => setError(toErrorMessage(value)));
          }}
        >
          <input
            name="email"
            type="email"
            placeholder="user@example.com"
            required
          />
          <select name="role" defaultValue="viewer">
            <option value="viewer">Viewer</option>
            <option value="member">Member</option>
            <option value="admin">Admin</option>
          </select>
          <DatasetGrants />
          <label>
            <input type="checkbox" name="clearGrants" />
            Clear dataset grants
          </label>
          <button className="btn btn-primary">Add or update member</button>
        </form>
      </section>

      <section className="tables">
        <h3>Tables</h3>
        {tables.isLoading && <p>Loading…</p>}
        {tables.isError && <QueryError what="tables" error={tables.error} />}
        {tablesByDataset(tables.data).map((group) => (
          <div className="dataset-tables" key={group.dataset}>
            <h4>{group.dataset}</h4>
            <ul className="compact-list">
              {group.tables.map((table) => (
                <li key={table.name}>
                  <div>
                    <strong>{table.name}</strong>
                    <span>{table.description}</span>
                  </div>
                </li>
              ))}
            </ul>
          </div>
        ))}
        {tables.data && tables.data.tables.length === 0 && (
          <p>No signal tables provisioned yet for this dataset.</p>
        )}
        <button
          className="btn"
          onClick={() => provisionMutation.mutate()}
          disabled={provisionMutation.isPending}
        >
          Provision tables
        </button>
      </section>

      {who.user?.is_instance_admin && (
        <section className="instance-admin">
          <h3>New tenant</h3>
          <form
            onSubmit={(event) => {
              event.preventDefault();
              const form = event.currentTarget;
              const data = new FormData(form);
              const id = String(data.get("id") ?? "").trim();
              const dataset = String(data.get("dataset") ?? "").trim();
              createTenant({
                id,
                name: String(data.get("name") ?? "").trim(),
                default_dataset: dataset || undefined,
              })
                .then(() => onTenantCreated(id, dataset))
                .catch((value) => setError(toErrorMessage(value)));
            }}
          >
            <input name="id" placeholder="tenant-id" required />
            <input name="name" placeholder="Tenant name" required />
            <input name="dataset" placeholder="default dataset" />
            <button className="btn btn-primary">Create tenant</button>
          </form>
        </section>
      )}
    </Dialog>
  );
}
