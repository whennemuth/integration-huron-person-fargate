/**
 * What a browser is told the dashboard's answers are (dashboard/src/handlers/ResponseHeaders.ts), once they have passed
 * through the sign-in's viewer-response edge function: the one shibboleth-sp-at-edge deploys, taken from the package. It
 * turns a Content-Type of exactly `application/json` into `text/html`, which would run any markup in a JSON answer.
 */
import { dirname, join } from 'path';
import { RoutePermissions } from '../dashboard/src/authorization/RoutePermissions';
import { LambdaFunctionUrlEvent, LambdaFunctionUrlResult } from '../dashboard/src/handlers/DashboardTypes';
import { OriginHeader } from '../dashboard/src/handlers/OriginVerification';
import { COOKIE, event, json, loadHandler, signedInEnvironment } from './support/OfflineDashboard';
import { TestSignIn } from './support/TestSignIn';

const JSON_TYPE = 'application/json; charset=utf-8';
const HTML_TYPE = 'text/html; charset=utf-8';
const MARKUP = '<img src=x onerror=alert(1)>';

const signIn = new TestSignIn();
const jdoe = signIn.cookie({ buPrincipal: ['jdoe'], givenName: [MARKUP], sn: ['Doe'] }, COOKIE);

type EdgeResponse = { headers: Record<string, { key: string; value: string }[]> };

/** The headers as a browser gets them: passed through the deployed function itself, as CloudFront would */
const atBrowser = async (result: Pick<LambdaFunctionUrlResult, 'headers'>): Promise<{ type?: string; nosniff?: string }> => {
  const built = join(dirname(require.resolve('shibboleth-sp-at-edge/package.json')), 'build', 'edge-viewer-response.js');
  const { handler } = require(built) as { handler: (event: unknown) => Promise<EdgeResponse> };
  const headers = Object.fromEntries(
    Object.entries(result.headers ?? {}).map(([key, value]) => [key.toLowerCase(), [{ key, value: `${value}` }]])
  );
  const response = await handler({ Records: [{ cf: { response: { status: '200', headers } } }] });
  return { type: response.headers['content-type']?.[0].value, nosniff: response.headers['x-content-type-options']?.[0].value };
};

// The handler's modules load (and compile) on the first request
jest.setTimeout(60_000);

describe("answers behind the sign-in's viewer-response edge function", () => {
  let loaded: ReturnType<typeof loadHandler>;

  beforeAll(() => { loaded = loadHandler(signedInEnvironment(signIn)); });
  afterAll(() => loaded.restore());
  beforeEach(() => {
    (['log', 'info', 'warn', 'error'] as const).forEach(level => jest.spyOn(console, level).mockImplementation(() => {}));
    holding('Admin');
  });
  afterEach(() => jest.restoreAllMocks());

  /** Start afresh, with jdoe holding these roles ('' for none) */
  const holding = (roles: string) => {
    process.env.USER_ROLES = roles;
    loaded.ServiceProvider.resetOfflineState();
  };

  const ask = (method: string, path: string, options: { body?: object; query?: Record<string, string> } = {}) =>
    loaded.handler(event(method, path, { cookie: jdoe, ...options }));

  const expectType = async (result: LambdaFunctionUrlResult, status: number, type: string) => {
    expect({ status: result.statusCode, ...await atBrowser(result) }).toEqual({ status, type, nosniff: 'nosniff' });
  };

  it('is a function that turns a bare application/json into text/html', async () => {
    // When this fails, the package no longer changes the type
    expect((await atBrowser({ headers: { 'Content-Type': 'application/json' } })).type).toBe('text/html');
  });

  const GET_ROUTES = Object.keys(RoutePermissions.ROUTES).filter(path => RoutePermissions.ROUTES[path].GET);

  it.each(GET_ROUTES)('leaves GET %s JSON', async path => {
    await expectType(await ask('GET', path), 200, JSON_TYPE);
  });

  it("leaves the run list with reports, a run's reports and a person's roles JSON", async () => {
    const list = await ask('GET', '/api/runs', { query: { include: 'report' } });
    await expectType(list, 200, JSON_TYPE);
    const { syncRunId } = json(list).items.find((item: any) => item.status === 'SUCCEEDED');
    for (const report of ['summary', 'chunks', 'errors']) {
      await expectType(await ask('GET', `/api/runs/${syncRunId}/${report}`), 200, JSON_TYPE);
    }
    await expectType(await ask('GET', `/api/runs/${syncRunId}/changes`, { query: { changeType: 'NEW' } }), 200, JSON_TYPE);
    await expectType(await ask('GET', '/api/access/assignments/jdoe'), 200, JSON_TYPE);
  });

  it('leaves answers JSON that carry markup a user supplied', async () => {
    // Anyone signed in, even with no role, can put text in the audit trail: a refused lookup records what was asked for
    holding('');
    expect((await ask('POST', '/api/person-lookup', { body: { personId: MARKUP } })).statusCode).toBe(403);
    const store = loaded.ServiceProvider.getAuditStore();
    holding('Admin');
    jest.spyOn(loaded.ServiceProvider, 'getAuditStore').mockReturnValue(store);
    const trail = await ask('GET', '/api/audit');
    expect(json(trail).items).toContainEqual(expect.objectContaining({ decision: 'DENIED', target: MARKUP }));
    await expectType(trail, 200, JSON_TYPE);

    // A name comes from the sign-in's claims
    const me = await ask('GET', '/api/me');
    expect(json(me).user.displayName).toBe(`${MARKUP} Doe`);
    await expectType(me, 200, JSON_TYPE);
  });

  it('leaves the POST routes JSON', async () => {
    const person = { personId: 'U1234567' };
    await expectType(await ask('POST', '/api/person-lookup', { body: { ...person, system: 'source' } }), 200, JSON_TYPE);
    await expectType(await ask('POST', '/api/person-sync/preview', { body: { ...person, operation: 'update' } }), 200, JSON_TYPE);
    await expectType(await ask('POST', '/api/person-sync/preview-experiment', { body: { ...person, personJson: '{}' } }), 200, JSON_TYPE);
    await expectType(await ask('POST', '/api/person-sync', { body: { ...person, operation: 'update' } }), 200, JSON_TYPE);
    await expectType(await ask('POST', '/api/bulk-sync/plan', { body: { runType: 'full' } }), 200, JSON_TYPE);
  });

  // CloudFront doesn't call the function for an answer of 400 or more, but these shouldn't depend on that
  it('leaves refusals and errors JSON', async () => {
    await expectType(await ask('GET', '/api/nothing'), 403, JSON_TYPE);
    await expectType(await ask('DELETE', '/api/me'), 405, JSON_TYPE);
    await expectType(await ask('POST', '/api/person-lookup'), 400, JSON_TYPE);
    await expectType(await ask('GET', '/api/audit', { query: { principal: MARKUP } }), 400, JSON_TYPE);
    jest.spyOn(loaded.ServiceProvider, 'getSystemStatusService').mockImplementation(() => { throw new Error(MARKUP); });
    await expectType(await ask('GET', '/api/status'), 500, JSON_TYPE);
  });

  it('keeps the page HTML', async () => {
    await expectType(await ask('GET', '/dashboard'), 200, HTML_TYPE);
    await expectType(await ask('GET', '/nothing'), 404, HTML_TYPE);
  });

  it("leaves origin verification's refusals JSON", async () => {
    const saved = process.env;
    const refusal = (headers: Record<string, string>) =>
      new OriginHeader({ ...event('GET', '/api/me'), headers } as LambdaFunctionUrlEvent).getVerificationResult().errorResponse!;
    try {
      process.env = { ...saved, AWS_LAMBDA_FUNCTION_NAME: 'dashboard', ORIGIN_VERIFY_SECRET: 'expected' };
      await expectType(refusal({}), 403, JSON_TYPE);
      await expectType(refusal({ 'x-origin-verify': 'another' }), 403, JSON_TYPE);
      delete process.env.ORIGIN_VERIFY_SECRET;
      await expectType(refusal({ 'x-origin-verify': 'expected' }), 500, JSON_TYPE);
    } finally {
      process.env = saved;
    }
  });
});
