import { QueryClientProvider } from "@tanstack/react-query";
import type { Meta, StoryObj } from "@storybook/react-vite";
import { MemoryRouter } from "react-router";
import { testQueryClient } from "../../lib/queryClient";
import type { LoginConfigResponse } from "../../api/session";
import type { JsonRoute } from "../../stories/fetchStub";
import { StoryFetchStub } from "../../stories/StoryFetchStub";
import { DarkScope } from "../../stories/DarkScope";
import { pageFrame } from "../../stories/PageFrame";
import { LoginRoute } from "./LoginRoute";

const okta = {
  id: "okta",
  name: "Okta",
  start_url: "/ui/session/oidc/okta/start",
};
const google = {
  id: "google",
  name: "Google",
  start_url: "/ui/session/oidc/google/start",
};

function routesFor(config: LoginConfigResponse): JsonRoute[] {
  return [
    // "/ui/session" is a substring of "/ui/session/config" — anchor the
    // session route's end so it doesn't also swallow the config request
    // (routes are matched last-defined-wins, see installFetchStub).
    {
      match: /\/ui\/session$/,
      method: "GET",
      status: 401,
      body: { error: "not signed in" },
    },
    { match: "/ui/session/config", method: "GET", body: config },
  ];
}

function LoginPage({ config }: { config: LoginConfigResponse }) {
  return (
    <StoryFetchStub routes={routesFor(config)}>
      <QueryClientProvider client={testQueryClient()}>
        <MemoryRouter initialEntries={["/login"]}>
          <LoginRoute />
        </MemoryRouter>
      </QueryClientProvider>
    </StoryFetchStub>
  );
}

const meta = {
  title: "Pages/Login",
  parameters: { layout: "fullscreen" },
  decorators: [pageFrame],
} satisfies Meta<typeof LoginPage>;

export default meta;
type Story = StoryObj<typeof meta>;

export const PasswordOnly: Story = {
  render: () => (
    <LoginPage
      config={{
        demo: null,
        oidc: null,
        oidc_providers: [],
        password_enabled: true,
      }}
    />
  ),
};

export const Dark: Story = {
  render: () => (
    <DarkScope>
      <LoginPage
        config={{
          demo: null,
          oidc: okta,
          oidc_providers: [okta],
          password_enabled: true,
        }}
      />
    </DarkScope>
  ),
};

export const SsoAndPassword: Story = {
  render: () => (
    <LoginPage
      config={{
        demo: null,
        oidc: okta,
        oidc_providers: [okta],
        password_enabled: true,
      }}
    />
  ),
};

export const MultipleSsoProviders: Story = {
  render: () => (
    <LoginPage
      config={{
        demo: null,
        oidc: okta,
        oidc_providers: [okta, google],
        password_enabled: true,
      }}
    />
  ),
};

export const DemoEnabled: Story = {
  render: () => (
    <LoginPage
      config={{
        demo: { username: "demo@example.com", password: "demo" },
        oidc: null,
        oidc_providers: [],
        password_enabled: true,
      }}
    />
  ),
};
