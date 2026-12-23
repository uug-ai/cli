package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/uug-ai/cli/actions"
)

func promptAction() string {
	choices := []string{
		"vault-to-hub-migration",
		"reprocess-media",
		"organisations-bootstrap",
		"organisations-backfill",
		"organisations-authorization-mode",
		"organisations-cleanup-access-references",
		"organisations-domain-slugs",
		"projects-bootstrap",
		"migrate-legacy-media",
		"backfill-device-names",
		"backfill-project-channels",
		"migrate-floor-plan-assets",
		"audit-legacy-compat",
		"generate-default-labels",
		"check-indexes",
		"seed-media",
		"seed-users",
		"seed-devices",
		"seed-groups",
		"seed-markers",
		"seed-database",
	}
	fmt.Println("Select an action:")
	for i, c := range choices {
		fmt.Printf("  %d) %s\n", i+1, c)
	}
	var sel int
	for {
		fmt.Print("Enter number: ")
		_, err := fmt.Scanln(&sel)
		if err == nil && sel >= 1 && sel <= len(choices) {
			return choices[sel-1]
		}
		fmt.Println("Invalid choice.")
	}
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "dlq" {
		os.Exit(actions.RunDLQ(os.Args[2:], os.Stdout, os.Stderr))
	}

	fmt.Println(`
     _    _ _    _  _____     _____ _ _ 
    | |  | | |  | |/ ____|   / ____(_) |
    | |  | | |  | | |  __   | |     _| |
    | |  | | |  | | | |_ |  | |    | | |
    | |__| | |__| | |__| |  | |____| | |
    \____/ \____/ \_____|   \_____|_|_|
                                        
    `)

	action := flag.String("action", "", "Action to take")

	mongodbURI := flag.String("mongodb-uri", "", "MongoDB URI")
	mongodbHost := flag.String("mongodb-host", "", "MongoDB Host")
	mongodbPort := flag.String("mongodb-port", "", "MongoDB Port")
	mongodbSourceDatabase := flag.String("mongodb-source-database", "", "MongoDB Source Database")
	mongodbDestinationDatabase := flag.String("mongodb-destination-database", "", "MongoDB Destination Database")
	mongodbDatabaseCredentials := flag.String("mongodb-database-credentials", "", "MongoDB Database Credentials")
	mongodbUsername := flag.String("mongodb-username", "", "MongoDB Username")
	mongodbPassword := flag.String("mongodb-password", "", "MongoDB Password")
	queueName := flag.String("queue", "", "The queue used to transfer the data")
	vaultUrl := flag.String("vault-url", "", "Vault API URL override (e.g. https://vault.example.com/api)")
	vaultMongodbURI := flag.String("vault-mongodb-uri", "", "MongoDB URI of Vault's database, when it is on another cluster than Hub's (migrate-floor-plan-assets)")
	assetsAccount := flag.String("assets-account", "", "Vault account name of the Hub assets account (migrate-floor-plan-assets)")
	moveInlineImages := flag.Bool("move-inline-images", false, "Also upload floor plan images kept as data URLs in the site document to the assets account (migrate-floor-plan-assets; needs -vault-url and VAULT_ASSETS_ACCESS_KEY / VAULT_ASSETS_SECRET_KEY)")
	username := flag.String("username", "", "Specific username to target")
	organisationId := flag.String("organisation-id", "", "Specific organisation/user ID to target")
	authorizationMode := flag.String("authorization-mode", "", "Organisation authorization mode for organisations-authorization-mode: legacy, shadow or rbac")
	startTimestamp := flag.Int64("start-timestamp", 0, "Start Timestamp")
	endTimestamp := flag.Int64("end-timestamp", 0, "End Timestamp")
	migrationTimeoutMinutes := flag.Int("migration-timeout-minutes", 60, "Timeout in minutes for migration scans (0 disables timeout)")
	skipMatchedCount := flag.Bool("skip-matched-count", true, "Skip initial CountDocuments in migrate-legacy-media for better performance on large datasets")
	migrationVersion := flag.Int("migration-version", 1, "Migration step version (defaults to latest supported)")
	checkMigrationIndexes := flag.Bool("check-migration-indexes", false, "Check required migration indexes and report their status")
	applyMigrationIndexes := flag.Bool("apply-migration-indexes", false, "Create missing registered migration indexes")
	generateDefaultMarkerOptions := flag.Bool("generate-default-marker-options", false, "When running migrate-legacy-media, generate default classification marker_options for users in the organisation scope")
	timezone := flag.String("timezone", "", "Timezone")
	mode := flag.String("mode", "dry-run", "Mode")
	pipeline := flag.String("pipeline", "monitor,sequence", "Provide the pipeline to execute")
	operationCount := flag.Int("operation-count", 0, "Minimum resolved operations required to keep an existing analysis")
	batchSize := flag.Int("batch-size", 10, "Batch Size")
	batchDelay := flag.Int("batch-delay", 1000, "Batch Delay in milliseconds")
	labelNames := flag.String("label-names", "", "Names of the labels to generate separated by comma")
	target := flag.Int("target", 0, "Total documents to insert (required)")
	parallel := flag.Int("parallel", 0, "Concurrent batch workers (required)")
	dbName := flag.String("db", "", "Database name (required)")
	mediaCollName := flag.String("media-collection", "media", "Media collection name (required)")
	userCollName := flag.String("user-collection", "users", "User collection name")
	deviceCollName := flag.String("device-collection", "devices", "Device collection name")
	subscriptionCollName := flag.String("subscription-collection", "subscriptions", "Subscription collection name")
	settingsCollName := flag.String("settings-collection", "settings", "Settings collection name")
	noIndex := flag.Bool("no-index", false, "Skip index creation")
	reportEvery := flag.Int("report-every", 10, "Report progress every N batches")
	userId := flag.String("user-id", "", "User ID to link media to")
	userName := flag.String("user-name", "", "User name for the media user")
	userPassword := flag.String("user-password", "", "User password for the media user")
	userEmail := flag.String("user-email", "", "User email for the media user")
	deviceCount := flag.Int("device-count", 0, "Number of devices to simulate")
	days := flag.Int("days", 7, "Number of past days to spread the media over")
	groupCollName := flag.String("groups-collection", "", "Groups collection name")
	markerCollName := flag.String("marker-collection", "", "Marker collection name")
	markerOptCollName := flag.String("marker-option-collection", "marker_options", "Marker option collection name")
	tagOptCollName := flag.String("tag-option-collection", "marker_tag_options", "Tag option collection name")
	eventOptCollName := flag.String("event-option-collection", "marker_event_options", "Event type option collection name")
	markerOptRangesCollName := flag.String("marker-option-ranges-collection", "marker_option_ranges", "Marker option ranges collection name")
	tagOptRangesCollName := flag.String("tag-option-ranges-collection", "marker_tag_option_ranges", "Tag option ranges collection name")
	eventTypeOptRangesCollName := flag.String("event-option-ranges-collection", "marker_event_option_ranges", "Event type option ranges collection name")
	existingUserIDHex := flag.String("existing-user-id", "", "Existing user ID to use as organisationId for markers")
	linkMedia := flag.Bool("link-media", false, "Link seeded markers to existing media")
	mediaFetchLimit := flag.Int("media-fetch-limit", 10000, "Maximum media items to preload for marker-media linking")
	markerBatchSize := flag.Int("marker-batch-size", 100, "Batch size for marker inserts")
	markerTarget := flag.Int("marker-target", 0, "Total markers to insert (required)")
	userPrefix := flag.String("user-prefix", "user", "Prefix for random users")
	// useExistingDevices := flag.Bool("use-existing-devices", false, "Use existing devices instead of creating new ones")
	collections := flag.String("collections", "", "Comma separated list of collections to migrate (default all)")
	indexVersion := flag.String("index-version", "", "Path to the indexes specification file")
	domains := flag.String("domains", "", "Comma separated list of compatibility domains (default: media,analysis,users,devices,groups,sites,settings)")
	collection := flag.String("collection", "", "Single registered collection to migrate")
	allCollections := flag.Bool("all", false, "Process every ready migration adapter")
	adapterVersion := flag.String("adapter-version", "", "Exact organisations-backfill adapter version")
	documentId := flag.String("document-id", "", "Single document ObjectID for diagnosis")
	resume := flag.Bool("resume", false, "Resume the matching migration checkpoint")
	restart := flag.Bool("restart", false, "Restart the matching migration checkpoint")
	stopOnConflict := flag.Bool("stop-on-conflict", false, "Stop after the first tenant conflict")
	reportFile := flag.String("report-file", "", "Optional path for the JSON migration report")
	stage := flag.String("stage", "", "Organisations bootstrap stage: owners, sub-users, or verify; backfill-project-channels stage: channels, alerts, or verify")
	bootstrapBatchSize := flag.Int("bootstrap-batch-size", 500, "Source cursor batch size for organisations-bootstrap")
	disabledProviders := flag.String("disabled-providers", "skip", "Alerts that deliver through a switched-off provider in backfill-project-channels: skip (leave on the legacy path), stop (convert, no longer sends there) or keep (convert, keeps sending)")
	legacyOrganisationPolicy := flag.String("legacy-org-policy", "report", "Legacy organisation policy for organisations-bootstrap: report or archive-delete")

	legacyDomain := flag.String("domain", "", "Legacy login domain for organisations-domain-slugs (optional; with -organisation-id, gives a shared domain to that organisation)")

	flag.Parse()

	if strings.TrimSpace(*action) == "" {
		*action = promptAction()
	}

	switch *action {
	case "vault-to-hub-migration":
		fmt.Println("Starting Vault to Hub migration...")
		actions.VaultToHubMigration(*mode,
			*mongodbURI,
			*mongodbHost,
			*mongodbPort,
			*mongodbSourceDatabase,
			*mongodbDestinationDatabase,
			*mongodbDatabaseCredentials,
			*mongodbUsername,
			*mongodbPassword,
			*queueName,
			*vaultUrl,
			*username,
			*startTimestamp,
			*endTimestamp,
			*timezone,
			*pipeline,
			*operationCount,
			*batchSize,
			*batchDelay,
		)
	case "reprocess-media":
		fmt.Println("Reprocessing media for analysis...")
		actions.ReprocessMedia(*mode,
			*mongodbURI,
			*mongodbHost,
			*mongodbPort,
			*mongodbSourceDatabase,
			*mongodbDestinationDatabase,
			*mongodbDatabaseCredentials,
			*mongodbUsername,
			*mongodbPassword,
			*queueName,
			*userId,
			*startTimestamp,
			*endTimestamp,
			*timezone,
			*batchSize,
			*batchDelay,
		)
	case "organisations-backfill":
		backfillBatchSize := *batchSize
		if !actions.WasFlagPassed("batch-size") {
			backfillBatchSize = 500
		}
		err := actions.OrganisationsBackfill(actions.OrganisationsBackfillConfig{
			Mode:                       *mode,
			MongoDBURI:                 *mongodbURI,
			MongoDBHost:                *mongodbHost,
			MongoDBPort:                *mongodbPort,
			MongoDBSourceDatabase:      *mongodbSourceDatabase,
			MongoDBDestinationDatabase: *mongodbDestinationDatabase,
			MongoDBDatabaseCredentials: *mongodbDatabaseCredentials,
			MongoDBUsername:            *mongodbUsername,
			MongoDBPassword:            *mongodbPassword,
			MigrationVersion:           *migrationVersion,
			AdapterVersion:             *adapterVersion,
			Collection:                 *collection,
			AllCollections:             *allCollections,
			BatchSize:                  backfillBatchSize,
			MigrationTimeoutMinutes:    *migrationTimeoutMinutes,
			OrganisationID:             *organisationId,
			DocumentID:                 *documentId,
			Resume:                     *resume,
			Restart:                    *restart,
			CheckMigrationIndexes:      *checkMigrationIndexes,
			ApplyMigrationIndexes:      *applyMigrationIndexes,
			StopOnConflict:             *stopOnConflict,
			ReportFile:                 *reportFile,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "organisations-backfill: %v\n", err)
			os.Exit(actions.OrganisationsBackfillExitCode(err))
		}
	case "organisations-bootstrap":
		err := actions.OrganisationsBootstrap(actions.OrganisationsBootstrapConfig{
			Mode:                       *mode,
			Stage:                      *stage,
			MongoDBURI:                 *mongodbURI,
			MongoDBHost:                *mongodbHost,
			MongoDBPort:                *mongodbPort,
			MongoDBSourceDatabase:      *mongodbSourceDatabase,
			MongoDBDestinationDatabase: *mongodbDestinationDatabase,
			MongoDBDatabaseCredentials: *mongodbDatabaseCredentials,
			MongoDBUsername:            *mongodbUsername,
			MongoDBPassword:            *mongodbPassword,
			MigrationVersion:           *migrationVersion,
			MigrationTimeoutMinutes:    *migrationTimeoutMinutes,
			Username:                   *username,
			OrganisationID:             *organisationId,
			BatchSize:                  *bootstrapBatchSize,
			LegacyOrganisationPolicy:   *legacyOrganisationPolicy,
			Resume:                     *resume,
			Restart:                    *restart,
			StopOnConflict:             *stopOnConflict,
			ReportFile:                 *reportFile,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "organisations-bootstrap: %v\n", err)
			os.Exit(actions.OrganisationsBootstrapExitCode(err))
		}
	case "organisations-authorization-mode":
		err := actions.OrganisationsAuthorizationMode(actions.OrganisationsAuthorizationModeConfig{
			Mode:              *mode,
			MongoDBURI:        *mongodbURI,
			Database:          *mongodbDestinationDatabase,
			OrganisationID:    *organisationId,
			AuthorizationMode: *authorizationMode,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "organisations-authorization-mode: %v\n", err)
			os.Exit(1)
		}
	case "organisations-cleanup-access-references":
		err := actions.OrganisationsCleanupAccessReferences(actions.OrganisationsCleanupAccessReferencesConfig{
			Mode:           *mode,
			MongoDBURI:     *mongodbURI,
			Database:       *mongodbDestinationDatabase,
			OrganisationID: *organisationId,
			ReportFile:     *reportFile,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "organisations-cleanup-access-references: %v\n", err)
			os.Exit(1)
		}
	case "organisations-domain-slugs":
		err := actions.OrganisationsDomainSlugs(actions.OrganisationsDomainSlugsConfig{
			Mode:           *mode,
			MongoDBURI:     *mongodbURI,
			Database:       *mongodbDestinationDatabase,
			Domain:         *legacyDomain,
			OrganisationID: *organisationId,
			ReportFile:     *reportFile,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "organisations-domain-slugs: %v\n", err)
			os.Exit(1)
		}
	case "projects-bootstrap":
		err := actions.ProjectsBootstrap(actions.ProjectsBootstrapConfig{
			Mode:                       *mode,
			Stage:                      *stage,
			MongoDBURI:                 *mongodbURI,
			MongoDBHost:                *mongodbHost,
			MongoDBPort:                *mongodbPort,
			MongoDBSourceDatabase:      *mongodbSourceDatabase,
			MongoDBDestinationDatabase: *mongodbDestinationDatabase,
			MongoDBDatabaseCredentials: *mongodbDatabaseCredentials,
			MongoDBUsername:            *mongodbUsername,
			MongoDBPassword:            *mongodbPassword,
			MigrationVersion:           *migrationVersion,
			MigrationTimeoutMinutes:    *migrationTimeoutMinutes,
			Username:                   *username,
			OrganisationID:             *organisationId,
			BatchSize:                  *bootstrapBatchSize,
			Resume:                     *resume,
			Restart:                    *restart,
			StopOnConflict:             *stopOnConflict,
			ReportFile:                 *reportFile,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "projects-bootstrap: %v\n", err)
			os.Exit(actions.ProjectsBootstrapExitCode(err))
		}
	case "migrate-legacy-media":
		fmt.Printf("Running legacy media migration (%s)...\n", *mode)
		actions.MigrateLegacyMedia(*mode,
			*mongodbURI,
			*mongodbHost,
			*mongodbPort,
			*mongodbSourceDatabase,
			*mongodbDestinationDatabase,
			*mongodbDatabaseCredentials,
			*mongodbUsername,
			*mongodbPassword,
			*username,
			*organisationId,
			*startTimestamp,
			*endTimestamp,
			*migrationTimeoutMinutes,
			*skipMatchedCount,
			*migrationVersion,
			*checkMigrationIndexes,
			*applyMigrationIndexes,
			*generateDefaultMarkerOptions,
		)
	case "backfill-device-names":
		deviceNamesBatchSize := *batchSize
		if !actions.WasFlagPassed("batch-size") {
			deviceNamesBatchSize = 500
		}
		err := actions.BackfillDeviceNames(actions.DeviceNamesBackfillConfig{
			Mode:                       *mode,
			MongoDBURI:                 *mongodbURI,
			MongoDBHost:                *mongodbHost,
			MongoDBPort:                *mongodbPort,
			MongoDBSourceDatabase:      *mongodbSourceDatabase,
			MongoDBDestinationDatabase: *mongodbDestinationDatabase,
			MongoDBDatabaseCredentials: *mongodbDatabaseCredentials,
			MongoDBUsername:            *mongodbUsername,
			MongoDBPassword:            *mongodbPassword,
			DeviceCollection:           *deviceCollName,
			BatchSize:                  deviceNamesBatchSize,
			MigrationTimeoutMinutes:    *migrationTimeoutMinutes,
			ReportFile:                 *reportFile,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "backfill-device-names: %v\n", err)
			os.Exit(actions.DeviceNamesBackfillExitCode(err))
		}
	case "backfill-project-channels":
		err := actions.BackfillProjectChannels(actions.ProjectChannelsBackfillConfig{
			Mode:                       *mode,
			Stage:                      *stage,
			DisabledProviders:          *disabledProviders,
			OrganisationID:             *organisationId,
			MongoDBURI:                 *mongodbURI,
			MongoDBHost:                *mongodbHost,
			MongoDBPort:                *mongodbPort,
			MongoDBSourceDatabase:      *mongodbSourceDatabase,
			MongoDBDestinationDatabase: *mongodbDestinationDatabase,
			MongoDBDatabaseCredentials: *mongodbDatabaseCredentials,
			MongoDBUsername:            *mongodbUsername,
			MongoDBPassword:            *mongodbPassword,
			MigrationTimeoutMinutes:    *migrationTimeoutMinutes,
			ReportFile:                 *reportFile,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "backfill-project-channels: %v\n", err)
			os.Exit(actions.ProjectChannelsBackfillExitCode(err))
		}
	case "migrate-floor-plan-assets":
		err := actions.MigrateFloorPlanAssets(actions.FloorPlanAssetsMigrationConfig{
			Mode:                       *mode,
			MongoDBURI:                 *mongodbURI,
			MongoDBHost:                *mongodbHost,
			MongoDBPort:                *mongodbPort,
			MongoDBDatabaseCredentials: *mongodbDatabaseCredentials,
			MongoDBUsername:            *mongodbUsername,
			MongoDBPassword:            *mongodbPassword,
			HubDatabase:                *mongodbDestinationDatabase,
			VaultDatabase:              *mongodbSourceDatabase,
			VaultMongoDBURI:            *vaultMongodbURI,
			AssetsAccount:              *assetsAccount,
			MigrationTimeoutMinutes:    *migrationTimeoutMinutes,
			ReportFile:                 *reportFile,
			MoveInlineImages:           *moveInlineImages,
			VaultURL:                   *vaultUrl,
			// The keys come from the environment, as for hub-api, so they
			// stay out of the command line.
			AssetsAccessKey: os.Getenv("VAULT_ASSETS_ACCESS_KEY"),
			AssetsSecretKey: os.Getenv("VAULT_ASSETS_SECRET_KEY"),
			AssetsProvider:  os.Getenv("VAULT_ASSETS_PROVIDER"),
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "migrate-floor-plan-assets: %v\n", err)
			os.Exit(actions.FloorPlanAssetsMigrationExitCode(err))
		}
	case "audit-legacy-compat":
		fmt.Println("Running legacy compatibility audit...")
		actions.AuditLegacyCompatibility(*mode,
			*mongodbURI,
			*mongodbHost,
			*mongodbPort,
			*mongodbSourceDatabase,
			*mongodbDestinationDatabase,
			*mongodbDatabaseCredentials,
			*mongodbUsername,
			*mongodbPassword,
			*username,
			*organisationId,
			*startTimestamp,
			*endTimestamp,
			*domains,
		)
	case "generate-default-labels":
		fmt.Println("Generating default labels...")
		actions.GenerateDefaultLabels(*mode,
			*mongodbURI,
			*mongodbHost,
			*mongodbPort,
			*mongodbSourceDatabase,
			*mongodbDatabaseCredentials,
			*mongodbUsername,
			*mongodbPassword,
			*labelNames,
			*username,
		)
	case "check-indexes":
		fmt.Println("Checking indexes...")
		actions.CheckIndexes(
			*mongodbURI,
			*mongodbDestinationDatabase,
			*collections,
			*mode,
			*indexVersion,
		)
	case "seed-media":
		fmt.Println("Seeding synthetic media...")
		actions.SeedMedia(
			*target,
			*batchSize,
			*parallel,
			*mongodbURI,
			*dbName,
			*mediaCollName,
			*userCollName,
			*deviceCollName,
			*subscriptionCollName,
			*settingsCollName,
			*noIndex,
			*reportEvery,
			*userId,
			*userName,
			*userPassword,
			*userEmail,
			*deviceCount,
			*days,
		)
	case "seed-users":
		fmt.Println("Seeding synthetic users...")
		actions.SeedUsers(
			*userPrefix,
			*target,
			*mongodbURI,
			*dbName,
			*userCollName,
			*subscriptionCollName,
			*settingsCollName,
		)
	case "seed-devices":
		fmt.Println("Seeding synthetic devices...")
		actions.SeedDevices(
			*target,
			*mongodbURI,
			*dbName,
			*userCollName,
			*deviceCollName,
			*subscriptionCollName,
			*settingsCollName,
			*userId,
			*userName,
			*userPassword,
			*userEmail,
			*days,
			*noIndex,
		)
	case "seed-groups":
		fmt.Println("Seeding synthetic groups...")
		actions.SeedGroups(
			*target,
			*mongodbURI,
			*dbName,
			*groupCollName,
			*deviceCollName,
			*userId,
		)
	case "seed-markers":
		fmt.Println("Seeding synthetic markers...")
		actions.SeedMarkers(
			*markerTarget,
			*markerBatchSize,
			*parallel,
			*mongodbURI,
			*dbName,
			*deviceCollName,
			*groupCollName,
			*mediaCollName,
			*markerCollName,
			*markerOptCollName,
			*tagOptCollName,
			*eventOptCollName,
			*markerOptRangesCollName,
			*tagOptRangesCollName,
			*eventTypeOptRangesCollName,
			*existingUserIDHex,
			*linkMedia,
			*mediaFetchLimit,
			*deviceCount,
			*days,
		)
	case "seed-database":
		fmt.Println("Seeding deterministic full database...")
		actions.SeedDatabase(
			*mongodbURI,
			*dbName,
		)
	default:
		fmt.Println("Invalid action.")
	}
}
