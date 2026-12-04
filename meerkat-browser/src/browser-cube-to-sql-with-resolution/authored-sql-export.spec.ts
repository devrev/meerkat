import {
  createDuckDB,
  NODE_RUNTIME,
  VoidLogger,
} from '@duckdb/duckdb-wasm/dist/duckdb-node-blocking';
import { generateExportSqlFromQuery } from './browser-cube-to-sql-with-resolution';

describe('generateExportSqlFromQuery', () => {
  it('resolves source columns and preserves authored row order, the cap and CSV headers', async () => {
    const database = await createDuckDB(
      {
        mvp: {
          mainModule: require.resolve(
            '@duckdb/duckdb-wasm/dist/duckdb-mvp.wasm'
          ),
          mainWorker: '',
        },
      },
      new VoidLogger(),
      NODE_RUNTIME
    );
    await database.instantiate();
    const connection = database.connect();
    try {
      const sql = await generateExportSqlFromQuery({
        connection: { query: async (sql) => connection.query(sql) },
        sourceName: 'tickets',
        sourceSql:
          "SELECT col_0, col_1 FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) AS input(col_0, col_1) ORDER BY col_0 DESC",
        columns: [
          { name: 'col_1', header: 'Label', type: 'string' },
          { name: 'col_0', header: 'Owner', type: 'number' },
        ],
        resolutionConfig: {
          columnConfigs: [
            {
              name: 'tickets.col_0',
              type: 'number',
              source: 'owners',
              joinColumn: 'id',
              resolutionColumns: ['name'],
            },
          ],
          tableSchemas: [
            {
              name: 'owners',
              sql: "SELECT * FROM (VALUES (1, 'Ada'), (2, 'Bob'), (3, 'Cara')) AS users(id, name)",
              dimensions: [
                { name: 'id', sql: 'owners.id', type: 'number' },
                { name: 'name', sql: 'owners.name', type: 'string' },
              ],
              measures: [],
            },
          ],
        },
        rowLimit: 2,
      });

      const result = connection.query(sql);
      expect(result.schema.fields.map(({ name }) => name)).toEqual([
        'Label',
        'Owner',
      ]);
      expect(result.toArray().map((row) => row.toJSON())).toEqual([
        { Label: 'c', Owner: 'Cara' },
        { Label: 'b', Owner: 'Bob' },
      ]);
    } finally {
      connection.close();
    }
  });
});
