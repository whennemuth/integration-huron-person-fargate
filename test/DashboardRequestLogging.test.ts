/**
 * What the dashboard's handler logs of a request: its method and path, never the event. The event's headers hold the
 * sign-in cookie, which works as a login until it expires, and the origin secret CloudFront adds; its query string and
 * body hold what the person asked for.
 */
import { LambdaFunctionUrlEvent } from '../dashboard/src/handlers/DashboardTypes';
import { COOKIE, event, loadHandler, signedInEnvironment } from './support/OfflineDashboard';
import { TestSignIn } from './support/TestSignIn';

const signIn = new TestSignIn();
const jdoe = signIn.cookie({ buPrincipal: ['jdoe'] }, COOKIE);
const SECRETS = { cookie: jdoe, origin: 'cf-origin-verify-secret', query: 'query-value', body: 'body-value' };

// The handler's modules load (and compile) on the first request
jest.setTimeout(60_000);

describe('what the dashboard logs of a request', () => {
  let loaded: ReturnType<typeof loadHandler>;
  let lines: string[];

  beforeAll(() => { loaded = loadHandler(signedInEnvironment(signIn)); });
  afterAll(() => loaded.restore());
  beforeEach(() => {
    lines = [];
    (['log', 'info', 'warn', 'error', 'debug'] as const).forEach(level =>
      jest.spyOn(console, level).mockImplementation((...args: unknown[]) => {
        lines.push(args.map(arg => typeof arg === 'string' ? arg : JSON.stringify(arg)).join(' '));
      }));
    process.env.USER_ROLES = 'Admin';
    loaded.ServiceProvider.resetOfflineState();
  });
  afterEach(() => jest.restoreAllMocks());

  const ask = (method: string, path: string, options: Parameters<typeof event>[2] = {}) => {
    const request = event(method, path, { cookie: SECRETS.cookie, query: { note: SECRETS.query }, ...options });
    return loaded.handler({
      ...request,
      rawQueryString: `note=${SECRETS.query}`,
      cookies: [SECRETS.cookie],
      headers: { ...request.headers, 'x-origin-verify': SECRETS.origin }
    } as unknown as LambdaFunctionUrlEvent);
  };

  const expectNoSecrets = () => {
    const logged = lines.join('\n');
    // The token alone too, without the cookie's name
    const token = SECRETS.cookie.slice(SECRETS.cookie.indexOf('=') + 1);
    [...Object.values(SECRETS), token].forEach(secret => expect(logged.includes(secret)).toBe(false));
  };

  it('logs the method and path of each request, and none of its headers, query or body', async () => {
    expect((await ask('GET', '/dashboard')).statusCode).toBe(200);
    expect((await ask('GET', '/api/me')).statusCode).toBe(200);
    expect((await ask('POST', '/api/bulk-sync/plan', { body: { runType: SECRETS.body } })).statusCode).toBe(400);
    expect(lines).toEqual(expect.arrayContaining([
      'Dashboard handler invoked: GET /dashboard',
      'Dashboard handler invoked: GET /api/me',
      'Dashboard handler invoked: POST /api/bulk-sync/plan'
    ]));
    expectNoSecrets();
  });

  it('logs no more of a request it refuses', async () => {
    process.env.USER_ROLES = '';
    loaded.ServiceProvider.resetOfflineState();
    expect((await ask('GET', '/api/audit')).statusCode).toBe(403);
    expect((await ask('GET', '/api/nothing')).statusCode).toBe(403);
    expect(lines).toContain('Dashboard handler invoked: GET /api/audit');
    expectNoSecrets();
  });
});
