import {
  applyAliases,
  applySqlOverrides,
  BASE_DATA_SOURCE_NAME,
  ContextParams,
  getAggregatedSql as coreGetAggregatedSql,
  getResolvedTableSchema as coreGetResolvedTableSchema,
  getUnnestTableSchema as coreGetUnnestTableSchema,
  createBaseTableSchema,
  Dimension,
  generateRowNumberSql,
  memberKeyToSafeKey,
  Query,
  ResolutionConfig,
  ROW_ID_DIMENSION_NAME,
  shouldSkipResolution,
  TableSchema,
  wrapWithRowIdOrderingAndExclusion,
} from '@devrev/meerkat-core';
import {
  cubeQueryToSQL,
  type CubeQueryToSQLParams,
} from '../browser-cube-to-sql/browser-cube-to-sql';

export interface CubeQueryToSQLWithResolutionParams {
  connection: CubeQueryToSQLParams['connection'];
  query: Query;
  tableSchemas: TableSchema[];
  resolutionConfig: ResolutionConfig;
  columnProjections?: string[];
  contextParams?: ContextParams;
}

export const cubeQueryToSQLWithResolution = async ({
  connection,
  query,
  tableSchemas,
  resolutionConfig,
  columnProjections,
  contextParams,
}: CubeQueryToSQLWithResolutionParams) => {
  // Check if resolution should be skipped
  if (shouldSkipResolution(resolutionConfig, query, columnProjections)) {
    return await cubeQueryToSQL({
      connection,
      query,
      tableSchemas,
      contextParams,
    });
  }

  //
  // Why remove aliases?
  // The resolution pipeline (unnest → join lookups → re-aggregate) operates on field names
  // internally for consistency and simplicity. Using aliases throughout would complicate
  // the logic as we transform schemas through multiple steps.
  //
  // Alias handling strategy:
  // 1. Strip aliases here - work with field names (e.g., tickets__id, tickets__owners)
  // 2. Run entire resolution pipeline with field names
  // 3. At the final step (applyAliases), restore aliases from original schemas
  // 4. Generate final SQL with user-friendly aliases (e.g., "ID", "Owners")
  //
  // Benefits:
  // - Cleaner internal logic (no alias tracking through transformations)
  // - Single source of truth for aliases (original tableSchemas)
  // - Easier to debug (field names are consistent throughout pipeline)
  // - Separation of concerns (resolution logic vs. display formatting)
  const tableSchemasWithoutAliases: TableSchema[] = tableSchemas.map(
    (schema) => ({
      ...schema,
      dimensions: schema.dimensions.map((dim) => ({
        ...dim,
        alias: undefined, // Strip alias for resolution pipeline
      })),
      measures: schema.measures.map((measure) => ({
        ...measure,
        alias: undefined, // Strip alias
      })),
    })
  );

  const baseSql = await cubeQueryToSQL({
    connection,
    query,
    tableSchemas: tableSchemasWithoutAliases,
    contextParams,
  });

  return resolveQueryOutput({
    baseSql,
    tableSchemas,
    tableSchemasWithoutAliases,
    resolutionConfig,
    columnProjections: columnProjections ?? [
      ...(query.dimensions || []),
      ...query.measures,
    ],
    query,
    connection,
    contextParams,
  });
};

export interface AuthoredSqlExportColumn {
  name: string;
  header: string;
  type: Dimension['type'];
}

export interface GenerateExportSqlFromQueryParams {
  connection: CubeQueryToSQLParams['connection'];
  sourceSql: string;
  sourceName: string;
  columns: readonly AuthoredSqlExportColumn[];
  resolutionConfig: ResolutionConfig;
  rowLimit: number;
}

/** Resolve and project the named outputs of an already filtered and ordered SQL query. */
export const generateExportSqlFromQuery = async ({
  connection,
  sourceSql,
  sourceName,
  columns,
  resolutionConfig,
  rowLimit,
}: GenerateExportSqlFromQueryParams): Promise<string> => {
  if (!Number.isSafeInteger(rowLimit) || rowLimit <= 0) {
    throw new Error('Export row limit must be a positive safe integer');
  }
  if (columns.length === 0) {
    throw new Error('SQL export requires at least one output column');
  }

  const memberIdentifier = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
  if (
    !memberIdentifier.test(sourceName) ||
    columns.some(({ name }) => !memberIdentifier.test(name))
  ) {
    throw new Error('SQL export requires simple source and column names');
  }

  const columnProjections = columns.map(({ name }) => `${sourceName}.${name}`);
  const outputNames = columnProjections.map(memberKeyToSafeKey);
  if (
    new Set(outputNames.map((name) => name.toLowerCase())).size !==
    columns.length
  ) {
    throw new Error('SQL export requires distinct output column names');
  }

  const projection = columns
    .map(({ name }, index) => `"${name}" AS "${outputNames[index]}"`)
    .join(', ');
  const baseSql = `SELECT ${projection} FROM (\n${sourceSql}\n) AS __export_source LIMIT ${rowLimit}`;
  const dimensions = columns.map(({ name, type }) => ({
    name,
    sql: `"${name}"`,
    type,
  }));
  const tableSchema = {
    name: sourceName,
    sql: sourceSql,
    dimensions,
    measures: [],
  };
  const schemaWithHeaders = {
    ...tableSchema,
    dimensions: dimensions.map((dimension, index) => ({
      ...dimension,
      alias: columns[index].header,
    })),
  };

  return resolveQueryOutput({
    baseSql,
    tableSchemas: [schemaWithHeaders],
    tableSchemasWithoutAliases: [tableSchema],
    resolutionConfig,
    columnProjections,
    query: {},
    connection,
  });
};

const resolveQueryOutput = async ({
  baseSql,
  tableSchemas,
  tableSchemasWithoutAliases,
  resolutionConfig,
  columnProjections,
  query,
  connection,
  contextParams,
}: {
  baseSql: string;
  tableSchemas: TableSchema[];
  tableSchemasWithoutAliases: TableSchema[];
  resolutionConfig: ResolutionConfig;
  columnProjections: string[];
  query: Pick<Query, 'order'>;
  connection: CubeQueryToSQLParams['connection'];
  contextParams?: ContextParams;
}) => {
  const generateSql = (params: Omit<CubeQueryToSQLParams, 'connection'>) =>
    cubeQueryToSQL({ connection, ...params });
  const selectedColumns = new Set(columnProjections);
  const selectedResolutionConfig = {
    ...resolutionConfig,
    columnConfigs: resolutionConfig.columnConfigs.filter(({ name }) =>
      selectedColumns.has(name)
    ),
  };

  const baseSchema: TableSchema = createBaseTableSchema(
    baseSql,
    tableSchemasWithoutAliases,
    selectedResolutionConfig,
    [],
    columnProjections
  );

  // At this point, filters/sorts are baked into baseSql using original values
  // We can now override dimensions/measures in the base schema with custom SQL expressions for display
  const schemaWithOverrides = applySqlOverrides(
    baseSchema,
    selectedResolutionConfig
  );

  const safeResolutionConfig = {
    ...selectedResolutionConfig,
    columnConfigs: selectedResolutionConfig.columnConfigs.map((config) => ({
      ...config,
      name: memberKeyToSafeKey(config.name),
    })),
  };

  const rowIdDimension: Dimension = {
    name: ROW_ID_DIMENSION_NAME,
    sql: generateRowNumberSql(
      query,
      schemaWithOverrides.dimensions,
      BASE_DATA_SOURCE_NAME
    ),
    type: 'number',
    alias: ROW_ID_DIMENSION_NAME,
  };
  schemaWithOverrides.dimensions.push(rowIdDimension);

  // Generate SQL with row_id and unnested arrays
  const unnestTableSchema = await coreGetUnnestTableSchema({
    baseTableSchema: schemaWithOverrides,
    resolutionConfig: safeResolutionConfig,
    contextParams,
    cubeQueryToSQL: generateSql,
  });

  //  Apply resolution (join with lookup tables)
  const resolvedTableSchema = await coreGetResolvedTableSchema({
    baseTableSchema: unnestTableSchema,
    resolutionConfig: safeResolutionConfig,
    contextParams,
    columnProjections: [...columnProjections, ROW_ID_DIMENSION_NAME],
    cubeQueryToSQL: generateSql,
  });

  // Re-aggregate to reverse the unnest
  const aggregatedTableSchema = await coreGetAggregatedSql({
    resolvedTableSchema,
    resolutionConfig: safeResolutionConfig,
    contextParams,
    cubeQueryToSQL: generateSql,
  });

  // Apply aliases and generate final SQL
  const sqlWithAliases = await applyAliases({
    aggregatedTableSchema,
    originalTableSchemas: tableSchemas,
    resolutionConfig: safeResolutionConfig,
    contextParams,
    cubeQueryToSQL: generateSql,
  });

  // Wrap with row_id ordering and exclusion
  return wrapWithRowIdOrderingAndExclusion(
    sqlWithAliases,
    ROW_ID_DIMENSION_NAME
  );
};
