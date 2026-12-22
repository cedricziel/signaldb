import { test, expect } from '@grafana/plugin-e2e';
import { SignalDBDataSourceOptions, SignalDBSecureJsonData } from '../src/types';

test('save the Flight connection and encrypted API key', async ({
  createDataSourceConfigPage,
  readProvisionedDataSource,
  page,
}) => {
  const ds = await readProvisionedDataSource<SignalDBDataSourceOptions, SignalDBSecureJsonData>({
    fileName: 'datasources.yml',
  });
  const configPage = await createDataSourceConfigPage({ type: ds.type });
  await page.locator('#config-editor-router-url').fill(ds.jsonData.routerUrl ?? '');
  await page.locator('#config-editor-tenant-id').fill(ds.jsonData.tenantId ?? '');
  await page.locator('#config-editor-dataset-id').fill(ds.jsonData.datasetId ?? '');
  await page.getByPlaceholder('Optional API key').fill(ds.secureJsonData?.apiKey ?? '');
  // The backend has no CheckHealth service. Verify the persisted settings on save.
  const path = `/api/datasources/uid/${configPage.datasource.uid}`;
  const saved = await configPage.saveAndTest({ path });
  await expect(saved).toBeOK();
  expect((await saved.json()).datasource).toMatchObject({
    jsonData: ds.jsonData,
    secureJsonFields: { apiKey: true },
  });
});
