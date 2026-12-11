/**
 * Tests the landscape dashboard's resource wiring (dashboard/lib): the names of the pipeline
 * resources it reads, the Lambda's environment and read-only grants on them, and the landscape's
 * registry parameter.
 */
import { App, Stack } from 'aws-cdk-lib';
import { Match, Template } from 'aws-cdk-lib/assertions';
import { IContext as LandscapeContext } from '../context/IContext';
import { AuthenticationMode, IContext as DashboardContext, DashboardSettings, toDashboardContext } from '../dashboard/context/IContext';
import { FunctionUrlOrigin } from '../dashboard/lib/FunctionUrl';
import { landscapeResources } from '../dashboard/lib/LandscapeResources';
import { getDashboardStackName } from '../dashboard/lib/DashboardStacks';

const makeLandscape = (storage: 's3' | 'dynamodb', withDashboard = true): LandscapeContext => ({
  STACK_ID: 'huron-person-fargate-processor',
  ITEMS_PER_CHUNK: 200,
  ACCOUNT: '111111111111',
  REGION: 'us-east-2',
  S3: { chunksBucket: 'huron-person-chunks' },
  TAGS: { Landscape: 'mock', Service: 'svc', Function: 'fn' },
  PREVIOUS_STORAGE_TYPE: storage,
  ...(withDashboard && {
    DASHBOARD: {
      STACK_ID: 'huron-person-dashboard',
      AUTHENTICATION_MODE: AuthenticationMode.PUBLIC,
      LAMBDA_TIMEOUT_SECONDS: 180,
      LAMBDA_MEMORY_SIZE_MB: 1024,
    }
  })
} as any);

describe('landscapeResources', () => {
  it('names the DynamoDB-mode resources, including the person history and current state tables', () => {
    expect(landscapeResources(makeLandscape('dynamodb'))).toEqual({
      landscape: 'mock',
      storageMode: 'dynamodb',
      integrationSecretName: 'huron-person-fargate-processor/integration/_config/mock',
      statisticsTableName: 'huron-person-fargate-processor-statistics-mock',
      personHistoryTableName: 'huron-person-fargate-processor-person-history-mock',
      personCurrentStateTableName: 'huron-person-fargate-processor-person-current-state-mock',
      chunksBucketName: 'huron-person-chunks-mock',
      chunkerFunctionName: 'chunker-subscriber-mock',
      processorSubscriberFunctionName: 'processor-subscriber-mock',
      chunkerClusterName: 'huron-person-cluster-mock',
      chunkerServiceName: 'Chunker',
      pipelineStackId: 'huron-person-fargate-processor',
      itemsPerChunk: 200,
      // No processorService in this context: EcsInfrastructure's fallback of 1
      processorMaxScalingCapacity: 1,
      sourceSimulatorFunctionName: 'source-simulator-mock',
      atomicCounterTableName: 'huron-person-fargate-processor-atomic-counter-mock',
      scheduleName: 'chunker-api-schedule-mock',
      scheduleRoleName: 'chunker-schedule-mock',
    });
  });

  it("passes the context's SCHEDULE cron, a new schedule's default, only when there is one", () => {
    const context = { ...makeLandscape('dynamodb'), SCHEDULE: { cronExpression: 'cron(0 4 * * ? *)' } } as any;
    expect(landscapeResources(context).scheduleDefaultCron).toBe('cron(0 4 * * ? *)');
    expect(landscapeResources(makeLandscape('dynamodb'))).not.toHaveProperty('scheduleDefaultCron');
  });

  it("passes the context's processor maximum, for Bulk sync's Processor tasks", () => {
    const context = { ...makeLandscape('dynamodb'), ECS: { processorService: { maxScalingCapacity: 3 } } } as any;
    expect(landscapeResources(context).processorMaxScalingCapacity).toBe(3);
  });

  it('names the source simulator only in a mock landscape', () => {
    const staging = landscapeResources({ ...makeLandscape('dynamodb'), TAGS: { Landscape: 'staging', Service: 'svc', Function: 'fn' } } as any);
    expect(staging).not.toHaveProperty('sourceSimulatorFunctionName');
    expect(staging).not.toHaveProperty('atomicCounterTableName');
  });

  it("takes none of a start's choices from the context: not its chunksPerTask, nor its previous-state flags", () => {
    const resources = landscapeResources({
      ...makeLandscape('dynamodb'), ECS: { chunkerService: { chunksPerTask: 3 } }, BULK_RESET: true, TRUST_PREVIOUS_STORAGE: true
    } as any);
    expect(resources).not.toHaveProperty('chunksPerTask');
    expect(resources).not.toHaveProperty('bulkReset');
    expect(resources).not.toHaveProperty('trustPreviousStorage');
  });

  it('has no person history table in S3 mode', () => {
    const resources = landscapeResources(makeLandscape('s3'));
    expect(resources.storageMode).toBe('s3');
    expect(resources.personHistoryTableName).toBeUndefined();
    expect(resources.personCurrentStateTableName).toBeUndefined();
    expect(resources.statisticsTableName).toBe('huron-person-fargate-processor-statistics-mock');
  });
});

describe('getDashboardStackName', () => {
  it('is the dashboard STACK_ID suffixed with the landscape', () => {
    expect(getDashboardStackName(makeLandscape('s3'))).toBe('huron-person-dashboard-mock');
  });

  it('is undefined when the landscape has no dashboard', () => {
    expect(getDashboardStackName(makeLandscape('s3', false))).toBeUndefined();
  });
});

describe('FunctionUrlOrigin', () => {
  const synthWithOrigin = (storage: 's3' | 'dynamodb', dashboardOverrides: Record<string, any> = {}) => {
    // No stack is bundled, so the Lambda entry is not built (no esbuild or generated templates needed)
    const app = new App({ context: { 'aws:cdk:bundling-stacks': [] } });
    const stack = new Stack(app, 'test-stack', { env: { account: '111111111111', region: 'us-east-2' } });
    const landscape = makeLandscape(storage);
    const settings = { ...landscape.DASHBOARD, ...dashboardOverrides } as unknown as DashboardSettings;
    const context: DashboardContext = toDashboardContext(landscape, settings);
    const origin = new FunctionUrlOrigin({ stack, context, landscapeResources: landscapeResources(landscape) });
    return { stack, origin, template: Template.fromStack(stack) };
  };
  const synth = (storage: 's3' | 'dynamodb', dashboardOverrides: Record<string, any> = {}) =>
    synthWithOrigin(storage, dashboardOverrides).template;

  it('points the Lambda at the landscape resources', () => {
    synth('dynamodb').hasResourceProperties('AWS::Lambda::Function', {
      FunctionName: 'huron-person-dashboard-mock-app-function',
      Timeout: 180,
      MemorySize: 1024,
      Environment: {
        Variables: Match.objectLike({
          INTEGRATION_SECRETS_ARN: 'huron-person-fargate-processor/integration/_config/mock',
          INTEGRATION_SECRETS_REGION: 'us-east-2',
          LANDSCAPE: 'mock',
          PREVIOUS_STORAGE_TYPE: 'dynamodb',
          DYNAMODB_STATISTICS_TABLE_NAME: 'huron-person-fargate-processor-statistics-mock',
          DYNAMODB_PERSON_HISTORY_TABLE_NAME: 'huron-person-fargate-processor-person-history-mock',
          CHUNKS_BUCKET: 'huron-person-chunks-mock',
        })
      }
    });
  });

  it('omits the person history table in S3 mode', () => {
    const template = synth('s3');
    const [fn] = Object.values(template.findResources('AWS::Lambda::Function'));
    expect(fn.Properties.Environment.Variables.DYNAMODB_PERSON_HISTORY_TABLE_NAME).toBeUndefined();
    expect(fn.Properties.Environment.Variables.PREVIOUS_STORAGE_TYPE).toBe('s3');
  });

  it('grants read-only access to the secret, tables and chunks bucket, but for Sync now\'s hash storage', () => {
    const template = synth('dynamodb');
    const statements = Object.values(template.findResources('AWS::IAM::Policy'))
      .flatMap((policy: any) => policy.Properties.PolicyDocument.Statement);
    const actions = statements.flatMap((s: any) => [s.Action].flat());

    expect(actions).toEqual(expect.arrayContaining([
      'secretsmanager:GetSecretValue', 'dynamodb:Query', 'dynamodb:GetItem', 's3:GetObject', 's3:ListBucket'
    ]));
    // No writes to the landscape's resources: starting a run invokes the chunker subscriber, which resets the
    // chunker's counters itself. The dashboard writes only its own tables, and the person tables for Sync now's
    // hash storage (both tested below).
    const ownTables = (s: any) => JSON.stringify(s.Resource).includes('accesstables');
    const personTableWrites = (s: any) => {
      const resource = JSON.stringify(s.Resource);
      return [s.Action].flat().every((a: string) => ['dynamodb:BatchGetItem', 'dynamodb:BatchWriteItem'].includes(a))
        && /person-(current-state|history)-mock/.test(resource) && !resource.includes('index');
    };
    const landscapeActions = statements.filter((s: any) => !ownTables(s) && !personTableWrites(s)).flatMap((s: any) => [s.Action].flat());
    expect(landscapeActions.some((a: string) => /^(dynamodb:(Put|Update|Delete|BatchWrite|TransactWrite)|s3:(Put|Delete))/.test(a))).toBe(false);

    const resources = JSON.stringify(statements.map((s: any) => s.Resource));
    expect(resources).toContain('table/huron-person-fargate-processor-statistics-mock/index/*');
    expect(resources).toContain('table/huron-person-fargate-processor-person-history-mock');
    expect(resources).toContain(':::huron-person-chunks-mock/*');
    // The atomic counter table only to read a mock landscape's reset record (GetItem: tested below)
    const counterActions = statements.filter((s: any) => JSON.stringify(s.Resource).includes('atomic-counter')).flatMap((s: any) => [s.Action].flat());
    expect(counterActions).toEqual(['dynamodb:GetItem']);
  });

  it("may record a synced person's hash (Sync now): batch reads and writes of their stored hash, batch writes of history", () => {
    const statements = Object.values(synth('dynamodb').findResources('AWS::IAM::Policy'))
      .flatMap((policy: any) => policy.Properties.PolicyDocument.Statement);
    const on = (table: string) => statements.filter((s: any) => JSON.stringify(s.Resource).includes(table));
    const actionsOn = (table: string) => on(table).flatMap((s: any) => [s.Action].flat()).sort();

    expect(actionsOn('person-current-state-mock')).toEqual(['dynamodb:BatchGetItem', 'dynamodb:BatchWriteItem']);
    // History: the reads every table gets (Run history's changes), and batch writes of new records only
    expect(actionsOn('person-history-mock')).toEqual(expect.arrayContaining(['dynamodb:BatchWriteItem']));
    expect(actionsOn('person-history-mock').some((a: string) => /^dynamodb:(Put|Update|Delete)Item/.test(a))).toBe(false);
    // Only the tables themselves, not their indexes
    expect(on('person-current-state-mock').every((s: any) => !JSON.stringify(s.Resource).includes('index'))).toBe(true);
  });

  it('may write no person table in S3 mode', () => {
    const statements = Object.values(synth('s3').findResources('AWS::IAM::Policy'))
      .flatMap((policy: any) => policy.Properties.PolicyDocument.Statement);
    expect(JSON.stringify(statements)).not.toContain('person-current-state');
    // The dashboard's own access and audit tables aside
    const landscapeActions = statements.filter((s: any) => !JSON.stringify(s.Resource).includes('accesstables'))
      .flatMap((s: any) => [s.Action].flat());
    expect(landscapeActions).not.toContain('dynamodb:BatchWriteItem');
  });

  it('may start a run as the schedule does: invoke the chunker subscriber, read both subscribers, nothing else', () => {
    const template = synth('dynamodb');
    const statements = Object.values(template.findResources('AWS::IAM::Policy'))
      .flatMap((policy: any) => policy.Properties.PolicyDocument.Statement)
      .filter((s: any) => [s.Action].flat().some((a: string) => a.startsWith('lambda:')));
    const resourcesOf = (action: string) => JSON.stringify(statements.filter((s: any) => [s.Action].flat().includes(action)).map((s: any) => s.Resource));

    expect(resourcesOf('lambda:InvokeFunction')).toContain('function:chunker-subscriber-mock');
    expect(resourcesOf('lambda:InvokeFunction')).not.toContain('processor-subscriber');
    expect(resourcesOf('lambda:GetFunctionConfiguration')).toContain('function:chunker-subscriber-mock');
    expect(resourcesOf('lambda:GetFunctionConfiguration')).toContain('function:processor-subscriber-mock');
    // Besides, in a mock landscape (this one), only the source simulator's URL lookup (tested below)
    expect(statements.flatMap((s: any) => [s.Action].flat()).every((a: string) =>
      ['lambda:InvokeFunction', 'lambda:GetFunctionConfiguration', 'lambda:GetFunctionUrlConfig'].includes(a))).toBe(true);
  });

  it("may keep its landscape's launch flag (put, get, delete one SSM parameter), and no other parameter", () => {
    const statements = Object.values(synth('dynamodb').findResources('AWS::IAM::Policy'))
      .flatMap((policy: any) => policy.Properties.PolicyDocument.Statement);
    const writes = statements.filter((s: any) => [s.Action].flat().some((a: string) => /^ssm:(Put|Delete)Parameter$/.test(a)));
    expect(writes).toHaveLength(1);
    expect([writes[0].Action].flat()).toEqual(['ssm:PutParameter', 'ssm:GetParameter', 'ssm:DeleteParameter']);
    const resource = JSON.stringify(writes[0].Resource);
    expect(resource).toContain(':parameter/hp-dashboard/launch-flags/mock');
    expect(resource).not.toContain('*');
  });

  it("may read a mock landscape's reset record (GetItem on its atomic counter table), and write nothing there", () => {
    const statements = Object.values(synth('dynamodb').findResources('AWS::IAM::Policy'))
      .flatMap((policy: any) => policy.Properties.PolicyDocument.Statement);
    const reads = statements.filter((s: any) => JSON.stringify(s.Resource).includes('atomic-counter'));
    expect(reads).toHaveLength(1);
    expect([reads[0].Action].flat()).toEqual(['dynamodb:GetItem']);
    expect(JSON.stringify(reads[0].Resource)).toContain('table/huron-person-fargate-processor-atomic-counter-mock');
  });

  it("may look up a mock landscape's source simulator's Function URL, and only that", () => {
    const template = synth('dynamodb');
    const statements = Object.values(template.findResources('AWS::IAM::Policy'))
      .flatMap((policy: any) => policy.Properties.PolicyDocument.Statement);
    const lookup = statements.filter((s: any) => [s.Action].flat().includes('lambda:GetFunctionUrlConfig'));
    expect(lookup).toHaveLength(1);
    expect([lookup[0].Action].flat()).toEqual(['lambda:GetFunctionUrlConfig']);
    expect(JSON.stringify(lookup[0].Resource)).toContain('function:source-simulator-mock');
    // Nothing that changes the simulator
    expect(statements.flatMap((s: any) => [s.Action].flat()).filter((a: string) => /^lambda:(Update|Put|Create|Delete)/.test(a))).toEqual([]);
    template.hasResourceProperties('AWS::Lambda::Function', {
      Environment: { Variables: Match.objectLike({ SOURCE_SIMULATOR_FUNCTION_NAME: 'source-simulator-mock' }) }
    });
  });

  it("may manage its landscape's bulk sync schedule only, read every landscape's, and pass only the schedule's role", () => {
    const template = synth('dynamodb');
    const statements = Object.values(template.findResources('AWS::IAM::Policy'))
      .flatMap((policy: any) => policy.Properties.PolicyDocument.Statement);
    const of = (action: string) => statements.filter((s: any) => [s.Action].flat().includes(action));
    const resourceText = (action: string) => JSON.stringify(of(action).map((s: any) => s.Resource));

    for (const action of ['scheduler:CreateSchedule', 'scheduler:UpdateSchedule', 'scheduler:DeleteSchedule']) {
      expect(resourceText(action)).toContain(':schedule/default/chunker-api-schedule-mock');
      expect(resourceText(action)).not.toContain('*');
    }
    expect(resourceText('scheduler:GetSchedule')).toContain(':schedule/default/chunker-api-schedule-*');
    expect(of('scheduler:ListSchedules').map((s: any) => s.Resource)).toEqual(['*']);
    expect(statements.flatMap((s: any) => [s.Action].flat()).filter((a: string) => a.startsWith('scheduler:')).sort()).toEqual([
      'scheduler:CreateSchedule', 'scheduler:DeleteSchedule', 'scheduler:GetSchedule', 'scheduler:ListSchedules', 'scheduler:UpdateSchedule',
    ]);

    const passRole = of('iam:PassRole');
    expect(passRole).toHaveLength(1);
    expect(JSON.stringify(passRole[0].Resource)).toContain(':role/chunker-schedule-mock');
    expect(passRole[0].Condition).toEqual({ StringEquals: { 'iam:PassedToService': 'scheduler.amazonaws.com' } });

    const [fn] = Object.values(template.findResources('AWS::Lambda::Function')) as any[];
    const variables = fn.Properties.Environment.Variables;
    expect(JSON.stringify(variables.SCHEDULE_ROLE_ARN)).toContain(':role/chunker-schedule-mock');
    expect(JSON.stringify(variables.SCHEDULE_TARGET_ARN)).toContain(':function:chunker-subscriber-mock');
    // No SCHEDULE in this context: no default cron
    expect(variables.SCHEDULE_DEFAULT_CRON).toBeUndefined();

    // The last scheduled start the chunker subscriber skipped: read its one parameter, write nothing there
    expect(JSON.stringify(of('ssm:GetParameter').map((s: any) => s.Resource))).toContain('parameter/hp-dashboard/schedule-refusals/mock');
    expect(JSON.stringify(of('ssm:PutParameter').map((s: any) => s.Resource))).not.toContain('schedule-refusals');
  });

  it("may read the chunker service's maximum for Parallel start, and change no scaling itself", () => {
    const template = synth('dynamodb');
    const actions = Object.values(template.findResources('AWS::IAM::Policy'))
      .flatMap((policy: any) => policy.Properties.PolicyDocument.Statement)
      .flatMap((s: any) => [s.Action].flat());
    expect(actions.filter((a: string) => a.startsWith('application-autoscaling:'))).toEqual(['application-autoscaling:DescribeScalableTargets']);
    expect(actions.filter((a: string) => a.startsWith('ecs:') || a.startsWith('cloudwatch:'))).toEqual([]);
    template.hasResourceProperties('AWS::Lambda::Function', {
      Environment: { Variables: Match.objectLike({ CHUNKER_CLUSTER_NAME: 'huron-person-cluster-mock', CHUNKER_SERVICE_NAME: 'Chunker' }) }
    });

    template.hasResourceProperties('AWS::Lambda::Function', {
      Environment: {
        Variables: Match.objectLike({
          CHUNKER_FUNCTION_NAME: 'chunker-subscriber-mock',
          PROCESSOR_SUBSCRIBER_FUNCTION_NAME: 'processor-subscriber-mock',
          PIPELINE_STACK_ID: 'huron-person-fargate-processor',
          ITEMS_PER_CHUNK: '200',
          // Bulk sync's Processor tasks: the context's processor maximum (EcsInfrastructure's fallback of 1 here)
          PROCESSOR_MAX_SCALING_CAPACITY: '1'
        })
      }
    });
  });

  it('registers the landscape in the landscape registry, with values derived from the context', () => {
    const template = synth('dynamodb', {
      LABEL: 'Mock', isDefault: true, ORIGIN: { subdomain: 'mock.person.huron.research-test.bu.edu' }, DNS: { hostedZone: 'research-test.bu.edu' }
    });
    const [registration] = Object.values(template.findResources('AWS::SSM::Parameter', {
      Properties: { Name: '/hp-dashboard/landscapes/mock' }
    }));
    expect(JSON.parse(registration.Properties.Value)).toEqual({
      landscape: 'mock', label: 'Mock', url: 'https://mock.person.huron.research-test.bu.edu', isDefault: true
    });
    expect(registration.Properties.Type).toBe('String');
    expect(registration.Properties.Description.length).toBeLessThanOrEqual(1024);
    template.hasResourceProperties('AWS::Lambda::Function', {
      Environment: { Variables: Match.objectLike({
        LANDSCAPES_PARAMETER_PATH: '/hp-dashboard/landscapes', DASHBOARD_DOMAIN: 'person.huron.research-test.bu.edu'
      }) }
    });
  });

  it('defaults the registry label to the landscape and isDefault to false, with no url without a subdomain', () => {
    const template = synth('dynamodb');
    const [registration] = Object.values(template.findResources('AWS::SSM::Parameter', {
      Properties: { Name: '/hp-dashboard/landscapes/mock' }
    }));
    expect(JSON.parse(registration.Properties.Value)).toEqual({ landscape: 'mock', label: 'mock', isDefault: false });
    const [fn] = Object.values(template.findResources('AWS::Lambda::Function'));
    expect(fn.Properties.Environment.Variables.DASHBOARD_DOMAIN).toBeUndefined();
  });

  it('passes the landscape tone to the Lambda only when set, and refuses one that names no tone', () => {
    const variables = (template: Template) => Object.values(template.findResources('AWS::Lambda::Function'))[0].Properties.Environment.Variables;
    expect(variables(synth('dynamodb', { LANDSCAPE_TONE: 'production' })).LANDSCAPE_TONE).toBe('production');
    // The mock-landscape default is applied by the Lambda, from LANDSCAPE: nothing is baked in for it
    expect(variables(synth('dynamodb')).LANDSCAPE_TONE).toBeUndefined();
    expect(() => synth('dynamodb', { LANDSCAPE_TONE: 'prod' })).toThrow("LANDSCAPE_TONE must be one of production, test, mock (got 'prod')");
  });

  it('grants read-only access to the registry path', () => {
    const statements = Object.values(synth('dynamodb').findResources('AWS::IAM::Policy'))
      .flatMap((policy: any) => policy.Properties.PolicyDocument.Statement);
    // The registry's statements; the launch flag's own parameter is tested above
    const ssm = statements.filter((s: any) => [s.Action].flat().some((a: string) => a.startsWith('ssm:'))
      && JSON.stringify(s.Resource).includes('/hp-dashboard/landscapes'));
    expect(ssm.flatMap((s: any) => [s.Action].flat())).toEqual(['ssm:GetParametersByPath']);
    // Nothing else may touch SSM besides reading the registry, keeping the launch flag, and reading the last skipped
    // scheduled start (tested with the schedule's grants)
    const others = statements.filter((s: any) => [s.Action].flat().some((a: string) => a.startsWith('ssm:')) && !ssm.includes(s));
    expect(others.map((s: any) => JSON.stringify(s.Resource))).toEqual([
      expect.stringContaining('/hp-dashboard/launch-flags/mock'),
      expect.stringContaining('/hp-dashboard/schedule-refusals/mock'),
    ]);
    const resources = JSON.stringify(ssm.map((s: any) => s.Resource));
    expect(resources).toContain(':parameter/hp-dashboard/landscapes\"');
    expect(resources).toContain(':parameter/hp-dashboard/landscapes/*');
  });

  describe('its own tables: role assignments and the audit trail', () => {
    it('makes the access and audit tables, named per landscape, destroyed with the stack', () => {
      const template = synth('dynamodb');
      template.hasResource('AWS::DynamoDB::Table', {
        DeletionPolicy: 'Delete',
        Properties: {
          TableName: 'huron-person-dashboard-access-mock',
          KeySchema: [{ AttributeName: 'buPrincipal', KeyType: 'HASH' }, { AttributeName: 'sk', KeyType: 'RANGE' }],
          BillingMode: 'PAY_PER_REQUEST'
        }
      });
      template.hasResource('AWS::DynamoDB::Table', {
        DeletionPolicy: 'Delete',
        Properties: {
          TableName: 'huron-person-dashboard-audit-mock',
          KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }, { AttributeName: 'sk', KeyType: 'RANGE' }],
          GlobalSecondaryIndexes: [Match.objectLike({
            IndexName: 'principal-index',
            KeySchema: [{ AttributeName: 'buPrincipal', KeyType: 'HASH' }, { AttributeName: 'sk', KeyType: 'RANGE' }],
            Projection: { ProjectionType: 'ALL' }
          })]
        }
      });
    });

    it('names them to the Lambda, in public mode too', () => {
      for (const mode of [AuthenticationMode.PUBLIC, AuthenticationMode.AUTHENTICATED]) {
        const overrides = mode === AuthenticationMode.AUTHENTICATED
          ? { AUTHENTICATION_MODE: mode, APP_LOGIN_HEADER: 'login', APP_LOGOUT_HEADER: 'logout', SHIBBOLETH: {} }
          : {};
        const template = synth('dynamodb', overrides);
        const [fn] = Object.values(template.findResources('AWS::Lambda::Function'));
        const variables = fn.Properties.Environment.Variables;
        expect(JSON.stringify(variables.ACCESS_TABLE_NAME)).toContain('accesstablesaccess');
        expect(JSON.stringify(variables.AUDIT_TABLE_NAME)).toContain('accesstablesaudit');
      }
    });

    it('gives the Lambda a JWT public key only when signing in, and never access to the Shibboleth secret', () => {
      const [publicFn] = Object.values(synth('dynamodb').findResources('AWS::Lambda::Function'));
      expect(publicFn.Properties.Environment.Variables.JWT_PUBLIC_KEY).toBeUndefined();
      const key = '-----BEGIN PUBLIC KEY-----\nMIIB\n-----END PUBLIC KEY-----';
      const app = new App({ context: { 'aws:cdk:bundling-stacks': [] } });
      const stack = new Stack(app, 'auth-stack', { env: { account: '111111111111', region: 'us-east-2' } });
      const landscape = makeLandscape('dynamodb');
      const settings = {
        ...landscape.DASHBOARD, AUTHENTICATION_MODE: AuthenticationMode.AUTHENTICATED,
        APP_LOGIN_HEADER: 'login', APP_LOGOUT_HEADER: 'logout', SHIBBOLETH: {}
      } as unknown as DashboardSettings;
      new FunctionUrlOrigin({ stack, context: toDashboardContext(landscape, settings), landscapeResources: landscapeResources(landscape), jwtPublicKey: key });
      const template = Template.fromStack(stack);
      const [fn] = Object.values(template.findResources('AWS::Lambda::Function'));
      expect(fn.Properties.Environment.Variables.JWT_PUBLIC_KEY).toBe(key);
      const resources = JSON.stringify(Object.values(template.findResources('AWS::IAM::Policy')).map((p: any) => p.Properties.PolicyDocument));
      expect(resources).not.toContain('shibsp');
    });

    it('lets the Lambda read and write them, and nothing else of theirs', () => {
      const statements = Object.values(synth('dynamodb').findResources('AWS::IAM::Policy'))
        .flatMap((policy: any) => policy.Properties.PolicyDocument.Statement)
        .filter((s: any) => JSON.stringify(s.Resource).includes('accesstables'));
      const actions = statements.flatMap((s: any) => [s.Action].flat());
      expect(actions).toEqual(expect.arrayContaining(['dynamodb:Query', 'dynamodb:PutItem', 'dynamodb:DeleteItem']));
      expect(actions.some((a: string) => /^dynamodb:(DeleteTable|UpdateTable|CreateTable)/.test(a))).toBe(false);
      const resources = JSON.stringify(statements.map((s: any) => s.Resource));
      expect(resources).toContain('accesstablesaccess');
      expect(resources).toContain('accesstablesaudit');
    });
  });

  it('references no other stack and keeps the origin verify secret per landscape', () => {
    const template = synth('dynamodb');
    expect(JSON.stringify(template.toJSON())).not.toContain('Fn::ImportValue');
    template.hasResourceProperties('AWS::SSM::Parameter', {
      Name: '/cloudfront/huron-person-dashboard/mock/origin-verify-secret'
    });
  });

  // Assertions compare booleans and lengths, never the value, so a failure cannot print a secret
  it('makes a long, header-safe origin verify secret, shared by the parameter, Lambda and CloudFront header, new on every synth', () => {
    const secretOf = ({ stack, origin, template }: ReturnType<typeof synthWithOrigin>) => {
      const [parameter] = Object.values(template.findResources('AWS::SSM::Parameter', {
        Properties: { Name: '/cloudfront/huron-person-dashboard/mock/origin-verify-secret' }
      }));
      const [fn] = Object.values(template.findResources('AWS::Lambda::Function'));
      const fromParameter: string = parameter.Properties.Value;
      const fromLambda: string = fn.Properties.Environment.Variables.ORIGIN_VERIFY_SECRET;
      // The header is not in the template (no distribution here), so read it from the origin's CloudFront config
      const headers = (origin.origin.bind(stack, { originId: 'test-origin' }).originProperty?.originCustomHeaders ?? []) as any[];
      const fromHeader = headers.find(({ headerName }) => headerName === 'X-Origin-Verify')?.headerValue;
      expect(fromParameter === fromLambda).toBe(true);
      expect(fromParameter === fromHeader).toBe(true);
      return fromParameter;
    };
    const first = secretOf(synthWithOrigin('dynamodb'));
    const second = secretOf(synthWithOrigin('dynamodb'));

    for (const secret of [first, second]) {
      // The prefix and 32 random bytes, base64url encoded (43 characters)
      expect(secret.length).toBe('cf-origin-verify-'.length + 43);
      expect(/^cf-origin-verify-[A-Za-z0-9_-]{43}$/.test(secret)).toBe(true);
    }
    expect(first === second).toBe(false);
  });
});
