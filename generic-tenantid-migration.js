const { Client } = require('pg');
const dbConfig = require('./db');

console.log('=== Loading generic-tenantid-migration.js ===');

// Cache for user-tenant mappings to avoid repeated queries
const userTenantCache = new Map();

/**
 * Get tenantId for a userId from UserTenantMapping table with caching
 * @param {Client} sourceClient - Database client
 * @param {string} userId - User ID to lookup
 * @returns {string|null} - tenantId or null if not found
 */
async function getTenantId(sourceClient, userId) {
  if (userTenantCache.has(userId)) {
    return userTenantCache.get(userId);
  }
  
  const res = await sourceClient.query(
    'SELECT "tenantId" FROM public."UserTenantMapping" WHERE "userId" = $1 LIMIT 1',
    [userId]
  );
  
  const tenantId = res.rows.length ? res.rows[0].tenantId : null;
  userTenantCache.set(userId, tenantId);
  return tenantId;
}

/**
 * Generic function to migrate tenantId for any table
 * @param {Object} tableConfig - Configuration for the table migration
 * @param {string} tableConfig.tableName - Name of the table to update
 * @param {string} tableConfig.primaryKeyColumn - Primary key column name
 * @param {string} tableConfig.userIdColumn - Column name that contains userId (default: "userId")
 * @param {string} tableConfig.tenantIdColumn - Column name that contains tenantId (default: "tenantId")
 * @param {string} tableConfig.updatedOnColumn - Column name for updated timestamp (optional)
 */
async function migrateGenericTenantId(tableConfig) {
  const {
    tableName,
    primaryKeyColumn,
    userIdColumn = 'userId',
    tenantIdColumn = 'tenantId',
    updatedOnColumn = 'updatedOn'
  } = tableConfig;

  console.log(`=== STARTING ${tableName.toUpperCase()} TENANT ID MIGRATION ===`);
  
  const sourceClient = new Client(dbConfig.source);
  const destClient = new Client(dbConfig.destination);
  
  try {
    await sourceClient.connect();
    await destClient.connect();
    console.log(`[${tableName.toUpperCase()} TENANT] Connected to databases`);

    // Get all records that need tenantId update
    const selectQuery = `
      SELECT "${primaryKeyColumn}", "${userIdColumn}", "${tenantIdColumn}"
      FROM public.${tableName} 
      WHERE "${userIdColumn}" IS NOT NULL
      AND ("${tenantIdColumn}" IS NULL OR "${tenantIdColumn}" = '')
    `;
    
    const selectResult = await sourceClient.query(selectQuery);
    console.log(`[${tableName.toUpperCase()} TENANT] Found ${selectResult.rows.length} ${tableName} records to update`);

    let updateCount = 0;
    let skipCount = 0;

    for (const record of selectResult.rows) {
      const primaryKeyValue = record[primaryKeyColumn];
      const userId = record[userIdColumn];
      
      try {
        // Get tenantId for this user
        const tenantId = await getTenantId(sourceClient, userId);
        
        if (tenantId) {
          // Build update query dynamically
          let updateQuery = `UPDATE public.${tableName} SET "${tenantIdColumn}" = $1`;
          let queryParams = [tenantId, primaryKeyValue];
          
          // Add updated timestamp if column exists
          if (updatedOnColumn) {
            updateQuery += `, "${updatedOnColumn}" = CURRENT_TIMESTAMP`;
          }
          
          updateQuery += ` WHERE "${primaryKeyColumn}" = $2`;
          
          const updateResult = await destClient.query(updateQuery, queryParams);
          
          if (updateResult.rowCount > 0) {
            updateCount++;
            console.log(`[${tableName.toUpperCase()} TENANT] ✅ Updated ${tableName} ${primaryKeyValue} with tenantId ${tenantId}`);
          }
        } else {
          skipCount++;
          console.log(`[${tableName.toUpperCase()} TENANT] ⚠️  No tenantId found for userId ${userId} in ${tableName} ${primaryKeyValue}`);
        }
        
      } catch (error) {
        console.error(`[${tableName.toUpperCase()} TENANT] Error processing ${tableName} ${primaryKeyValue}:`, error);
      }
    }
    
    console.log(`[${tableName.toUpperCase()} TENANT] Migration completed:`);
    console.log(`[${tableName.toUpperCase()} TENANT] - Updated: ${updateCount} records`);
    console.log(`[${tableName.toUpperCase()} TENANT] - Skipped: ${skipCount} records`);
    console.log(`[${tableName.toUpperCase()} TENANT] - Cache size: ${userTenantCache.size} users`);
    
  } catch (error) {
    console.error(`[${tableName.toUpperCase()} TENANT] Fatal error during migration:`, error);
    throw error;
  } finally {
    await sourceClient.end();
    await destClient.end();
    console.log(`[${tableName.toUpperCase()} TENANT] Disconnected from databases`);
  }
}

/**
 * Migrate all three tables mentioned by the user
 */
async function migrateAllTenantIds() {
  console.log('=== STARTING BULK TENANT ID MIGRATION FOR ALL TABLES ===');
  
  const tables = [
    {
      tableName: 'content_tracking',
      primaryKeyColumn: 'contentTrackingId',
      userIdColumn: 'userId',
      tenantIdColumn: 'tenantId',
      updatedOnColumn: 'updatedOn'
    },
    {
      tableName: 'user_course_certificate',
      primaryKeyColumn: 'usercertificateId',
      userIdColumn: 'userId',
      tenantIdColumn: 'tenantId',
      updatedOnColumn: 'updatedOn'
    }
    // Add more tables here as needed
  ];

  for (const tableConfig of tables) {
    try {
      await migrateGenericTenantId(tableConfig);
      console.log(`✅ Completed migration for ${tableConfig.tableName}`);
    } catch (error) {
      console.error(`❌ Failed migration for ${tableConfig.tableName}:`, error);
    }
    
    // Clear cache between tables to avoid memory buildup
    userTenantCache.clear();
    console.log('Cleared tenant cache between table migrations');
  }
  
  console.log('=== COMPLETED BULK TENANT ID MIGRATION FOR ALL TABLES ===');
}

// Run the migration only if this script is run directly
if (require.main === module) {
  console.log('Running generic-tenantid-migration.js directly');
  migrateAllTenantIds().catch(err => {
    console.error('Generic tenantId migration failed:', err);
    process.exit(1);
  });
} else {
  console.log('generic-tenantid-migration.js loaded as a module');
}

module.exports = {
  migrateGenericTenantId,
  migrateAllTenantIds,
  getTenantId
};