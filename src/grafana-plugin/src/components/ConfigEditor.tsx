import React, { ChangeEvent } from 'react';
import { InlineField, Input, SecretInput } from '@grafana/ui';
import { DataSourcePluginOptionsEditorProps } from '@grafana/data';
import { SignalDBDataSourceOptions, SignalDBSecureJsonData } from '../types';

interface Props extends DataSourcePluginOptionsEditorProps<SignalDBDataSourceOptions, SignalDBSecureJsonData> {}

export function ConfigEditor(props: Props) {
  const { onOptionsChange, options } = props;
  const { jsonData, secureJsonFields, secureJsonData } = options;

  const setJsonData = <K extends keyof SignalDBDataSourceOptions>(key: K, value: SignalDBDataSourceOptions[K]) => {
    onOptionsChange({
      ...options,
      jsonData: {
        ...jsonData,
        [key]: value,
      },
    });
  };

  const onRouterUrlChange = (event: ChangeEvent<HTMLInputElement>) => setJsonData('routerUrl', event.target.value);

  const onTimeoutChange = (event: ChangeEvent<HTMLInputElement>) => {
    const timeout = parseInt(event.target.value, 10);
    setJsonData('timeout', isNaN(timeout) ? undefined : timeout);
  };

  const onTenantIdChange = (event: ChangeEvent<HTMLInputElement>) =>
    setJsonData('tenantId', event.target.value || undefined);

  const onDatasetIdChange = (event: ChangeEvent<HTMLInputElement>) =>
    setJsonData('datasetId', event.target.value || undefined);

  const onAPIKeyChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({
      ...options,
      secureJsonData: {
        ...options.secureJsonData,
        apiKey: event.target.value,
      },
    });
  };

  const onResetAPIKey = () => {
    onOptionsChange({
      ...options,
      secureJsonFields: {
        ...options.secureJsonFields,
        apiKey: false,
      },
      secureJsonData: {
        ...options.secureJsonData,
        apiKey: '',
      },
    });
  };

  return (
    <>
      <InlineField
        label="Router URL"
        labelWidth={20}
        interactive
        tooltip="URL of the SignalDB router service (e.g., http://localhost:50053)"
      >
        <Input
          id="config-editor-router-url"
          onChange={onRouterUrlChange}
          value={jsonData.routerUrl || ''}
          placeholder="http://localhost:50053"
          width={50}
        />
      </InlineField>

      <InlineField label="Timeout (seconds)" labelWidth={20} interactive tooltip="Query timeout in seconds">
        <Input
          id="config-editor-timeout"
          onChange={onTimeoutChange}
          value={jsonData.timeout || ''}
          placeholder="30"
          width={20}
          type="number"
        />
      </InlineField>

      <InlineField
        label="Tenant ID"
        labelWidth={20}
        interactive
        tooltip="Tenant slug required for trace and profile queries"
      >
        <Input
          id="config-editor-tenant-id"
          onChange={onTenantIdChange}
          value={jsonData.tenantId || ''}
          placeholder="default"
          width={30}
        />
      </InlineField>

      <InlineField
        label="Dataset ID"
        labelWidth={20}
        interactive
        tooltip="Dataset slug required for trace and profile queries"
      >
        <Input
          id="config-editor-dataset-id"
          onChange={onDatasetIdChange}
          value={jsonData.datasetId || ''}
          placeholder="default"
          width={30}
        />
      </InlineField>

      <InlineField
        label="API Key"
        labelWidth={20}
        interactive
        tooltip="Optional API key for authentication (stored securely)"
      >
        <SecretInput
          isConfigured={secureJsonFields?.apiKey || false}
          id="config-editor-api-key"
          value={secureJsonData?.apiKey || ''}
          placeholder="Optional API key"
          width={50}
          onReset={onResetAPIKey}
          onChange={onAPIKeyChange}
        />
      </InlineField>
    </>
  );
}
