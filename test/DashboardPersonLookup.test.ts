const fetchRaw = jest.fn();

jest.mock('integration-huron-person', () => ({
  ...jest.requireActual('integration-huron-person'),
  BuCdmPersonDataSource: jest.fn().mockImplementation(() => ({ fetchRaw }))
}));

import { holdsPerson, PersonLookup } from '../dashboard/src/services/PersonLookup';

const BUID = 'U12345678';

/** What CDM answers for a BUID it doesn't know: a record of that personid with every section empty */
const emptyRecord = {
  personid: BUID,
  personBasic: { names: [], birthDate: null },
  contactInformation: { emails: [], addresses: [{}] },
  employeeInformation: {},
  studentInformation: ''
};

const personRecord = {
  personid: BUID,
  personBasic: { names: [{ firstName: 'Daffy', lastName: 'Duck' }] },
  contactInformation: { emails: [] }
};

describe('holdsPerson', () => {
  it('is false for the empty record CDM returns for an unknown BUID', () => {
    expect(holdsPerson(emptyRecord)).toBe(false);
    expect(holdsPerson({ personid: BUID })).toBe(false);
  });

  it('is true for a record with any section filled in', () => {
    expect(holdsPerson(personRecord)).toBe(true);
    expect(holdsPerson({ personid: BUID, employeeInformation: { title: 'Professor' } })).toBe(true);
  });
});

describe('PersonLookup source lookup', () => {
  let spies: jest.SpyInstance[];
  const lookup = new PersonLookup({ dataSource: {} } as any);

  beforeEach(() => {
    fetchRaw.mockReset();
    spies = (['log', 'warn'] as const).map(method => jest.spyOn(console, method).mockImplementation(() => {}));
  });

  afterEach(() => spies.forEach(spy => spy.mockRestore()));

  it('treats an unknown BUID (an empty record) as not found', async () => {
    fetchRaw.mockResolvedValue([emptyRecord]);

    const result = await lookup.lookup({ system: 'source-only', searchType: 'buid', personId: BUID } as any);

    expect(result.sourceData).toEqual([]);
  });

  it('finds a BUID whose record holds a person', async () => {
    fetchRaw.mockResolvedValue([personRecord]);

    const result = await lookup.lookup({ system: 'source-only', searchType: 'buid', personId: BUID } as any);

    expect(result.sourceData).toEqual([personRecord]);
  });
});
