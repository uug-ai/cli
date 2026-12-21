package actions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/uug-ai/cli/database"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readpref"
)

// migrate-floor-plan-assets moves existing floor plan images to the Vault
// assets account, so Vault's retention no longer deletes them.
//
// Hub uploaded floor plan images with the user's own storage account until
// hub-api stored them in a separate assets account. Vault keeps a file under
// its provider's path, not under the account, so no data has to move: the
// action changes who owns each image, in two places.
//
//  1. Hub: the floor plan's imageAsset.account becomes "assets", so hub-api
//     signs and deletes the image with the assets keys. The update repeats
//     the scanned file in its filter, so a replace or delete in the meantime
//     wins.
//  2. Vault: the image's media record moves to the assets account, so the
//     retention sweep, which selects files by account, skips it.
//
// Hub goes first: with directory "*" the assets account may sign any file on
// its providers, so the image keeps showing between the two writes. A floor
// plan already marked "assets" whose media record is still in another account
// gets only the Vault write, which repairs a run that stopped in between.

const (
	floorPlanAssetsExitOperational = 1
	floorPlanAssetsExitUsage       = 64

	// floorPlanAssetsHubAccount is the imageAsset.account value hub-api uses
	// for the assets account; an empty value means the user's own account.
	floorPlanAssetsHubAccount = "assets"
	// floorPlanAssetsMinLimitDays is the shortest day limit accepted for an
	// assets account on a Vault without unlimited retention (before v1.7.30).
	floorPlanAssetsMinLimitDays = 3650

	// floorPlanAssetsFilePrefix starts every floor plan image's file name in
	// Vault; anything else is never touched.
	floorPlanAssetsFilePrefix = "floor-plans/"

	floorPlanAssetsSitesCollection    = "sites"
	floorPlanAssetsUsersCollection    = "users"
	floorPlanAssetsMediaCollection    = "media"
	floorPlanAssetsAccountsCollection = "accounts"
)

// Per floor plan outcomes, as logged and counted.
const (
	floorPlanAssetsResultMove           = "move"
	floorPlanAssetsResultMoveVaultOnly  = "move-vault-only"
	floorPlanAssetsResultAlreadyMoved   = "already-moved"
	floorPlanAssetsResultLost           = "lost"
	floorPlanAssetsResultOtherProvider  = "other-provider"
	floorPlanAssetsResultUnknownAccount = "unknown-account"
	floorPlanAssetsResultUnexpectedFile = "unexpected-file"
)

type FloorPlanAssetsMigrationConfig struct {
	Mode                       string
	MongoDBURI                 string
	MongoDBHost                string
	MongoDBPort                string
	MongoDBDatabaseCredentials string
	MongoDBUsername            string
	MongoDBPassword            string
	// HubDatabase holds the sites (-mongodb-destination-database).
	HubDatabase string
	// VaultDatabase holds Vault's media and accounts (-mongodb-source-database).
	VaultDatabase string
	// VaultMongoDBURI connects to Vault's database when it is on another
	// cluster; empty uses the Hub connection.
	VaultMongoDBURI         string
	AssetsAccount           string
	MigrationTimeoutMinutes int
	ReportFile              string

	// MoveInlineImages also uploads images kept as data URLs in the site
	// document to the assets account (-move-inline-images). It needs
	// Vault's API (VaultURL) and the assets account's keys, read from
	// VAULT_ASSETS_ACCESS_KEY / VAULT_ASSETS_SECRET_KEY like hub-api.
	MoveInlineImages bool
	VaultURL         string
	AssetsAccessKey  string
	AssetsSecretKey  string
	// AssetsProvider is VAULT_ASSETS_PROVIDER; empty uses the account's
	// main provider.
	AssetsProvider string
}

type floorPlanAssetsReport struct {
	Mode          string `json:"mode"`
	HubDatabase   string `json:"hubDatabase"`
	VaultDatabase string `json:"vaultDatabase"`
	AssetsAccount string `json:"assetsAccount"`
	StartedAt     string `json:"startedAt"`
	CompletedAt   string `json:"completedAt"`
	// FloorPlans counts floor plans with an image in Vault (an imageAsset).
	FloorPlans int64 `json:"floorPlans"`
	// WithoutVaultImage counts map floor plans and images kept in the site
	// document; retention cannot delete those.
	WithoutVaultImage int64 `json:"withoutVaultImage"`
	AlreadyMoved      int64 `json:"alreadyMoved"`
	// ToMove counts floor plans that need a Hub and/or Vault write;
	// ToMoveVaultOnly is the part of them that needs only the Vault write.
	ToMove          int64 `json:"toMove"`
	ToMoveVaultOnly int64 `json:"toMoveVaultOnly"`
	// Lost counts images Vault has no record of: retention already deleted
	// them and they have to be uploaded again from the original file.
	Lost int64 `json:"lost"`
	// OtherProvider counts images on a provider the assets account doesn't
	// have; upload them again on the site to move them.
	OtherProvider int64 `json:"otherProvider"`
	// UnknownAccount counts floor plans whose imageAsset.account is neither
	// empty nor "assets"; they are left alone.
	UnknownAccount int64 `json:"unknownAccount"`
	// UnexpectedFile counts floor plans whose file name doesn't start with
	// "floor-plans/"; they are left alone.
	UnexpectedFile int64 `json:"unexpectedFile"`
	// InlineImages counts floor plans whose image is a data URL in the site
	// document. They are moved only with -move-inline-images; then
	// InlineToMove counts the valid ones and InlineInvalid the images
	// hub-api would refuse too (not PNG or JPEG, over 10 MiB, bad base64).
	InlineImages  int64                  `json:"inlineImages"`
	InlineToMove  int64                  `json:"inlineToMove"`
	InlineInvalid int64                  `json:"inlineInvalid"`
	Written       *floorPlanAssetsWrites `json:"written,omitempty"`
}

type floorPlanAssetsWrites struct {
	Moved int64 `json:"moved"`
	// ChangedMeanwhile counts floor plans whose image was replaced or
	// removed between the scan and the Hub write; nothing was changed.
	ChangedMeanwhile int64 `json:"changedMeanwhile"`
	// InlineMoved counts data URL images uploaded to the assets account and
	// replaced in the site; InlineChangedMeanwhile those whose floor plan
	// changed before the swap (the upload was removed again).
	InlineMoved            int64 `json:"inlineMoved"`
	InlineChangedMeanwhile int64 `json:"inlineChangedMeanwhile"`
	Errors                 int64 `json:"errors"`
}

type floorPlanAssetsError struct {
	code int
	err  error
}

func (e *floorPlanAssetsError) Error() string { return e.err.Error() }
func (e *floorPlanAssetsError) Unwrap() error { return e.err }

func FloorPlanAssetsMigrationExitCode(err error) int {
	if err == nil {
		return 0
	}
	var migrationError *floorPlanAssetsError
	if errors.As(err, &migrationError) {
		return migrationError.code
	}
	return floorPlanAssetsExitOperational
}

// floorPlanAssetRef is one floor plan image as stored in Hub.
type floorPlanAssetRef struct {
	SiteID      any
	FloorPlanID any
	File        string
	Provider    string
	Account     string
}

type floorPlanAssetsVaultAccount struct {
	Name               string
	Provider           string
	SecondaryProviders []string
	Limit              string
	UnlimitedRetention bool
	Directory          string
}

// keepsFiles reports whether the retention sweep leaves the account's files
// alone: unlimited retention, or a day limit of at least ten years on a Vault
// that has no unlimited retention yet.
func (account floorPlanAssetsVaultAccount) keepsFiles() bool {
	if account.UnlimitedRetention {
		return true
	}
	days, err := strconv.Atoi(strings.TrimSpace(account.Limit))
	return err == nil && days >= floorPlanAssetsMinLimitDays
}

type floorPlanAssetsHub interface {
	// FloorPlans returns every floor plan image stored in Vault, and how many
	// floor plans have none.
	FloorPlans(ctx context.Context) ([]floorPlanAssetRef, int64, error)
	// MarkAssets sets imageAsset.account to "assets" while the floor plan
	// still holds the scanned image in the user's account; false when it
	// no longer does.
	MarkAssets(ctx context.Context, ref floorPlanAssetRef) (bool, error)

	// CountInlineImages counts floor plans whose image is a data URL,
	// without loading the images.
	CountInlineImages(ctx context.Context) (int64, error)
	// InlineFloorPlans returns those floor plans with their images.
	InlineFloorPlans(ctx context.Context) ([]floorPlanInlineRef, error)
	// OwnerScope returns the organisation and project ids hub-api puts in
	// an image's path for the site's owner.
	OwnerScope(ctx context.Context, ownerID string) (string, string, error)
	// ReplaceInlineImage swaps the data URL for the uploaded asset while
	// the floor plan still holds that exact image; false when it no longer
	// does.
	ReplaceInlineImage(ctx context.Context, ref floorPlanInlineRef, asset floorPlanInlineAsset) (bool, error)
}

type floorPlanAssetsVault interface {
	Accounts(ctx context.Context, name string) ([]floorPlanAssetsVaultAccount, error)
	// MediaOwners returns the accounts of the media records for a file.
	MediaOwners(ctx context.Context, file, provider string) ([]string, error)
	// MoveMedia gives every media record for a file to the account.
	MoveMedia(ctx context.Context, file, provider, account string) (int64, error)
}

func normalizeFloorPlanAssetsConfig(config FloorPlanAssetsMigrationConfig) FloorPlanAssetsMigrationConfig {
	config.Mode = strings.ToLower(strings.TrimSpace(config.Mode))
	if config.Mode == "" {
		config.Mode = "dry-run"
	}
	config.MongoDBURI = strings.TrimSpace(config.MongoDBURI)
	config.VaultMongoDBURI = strings.TrimSpace(config.VaultMongoDBURI)
	config.HubDatabase = strings.TrimSpace(config.HubDatabase)
	config.VaultDatabase = strings.TrimSpace(config.VaultDatabase)
	config.AssetsAccount = strings.TrimSpace(config.AssetsAccount)
	config.ReportFile = strings.TrimSpace(config.ReportFile)
	config.VaultURL = strings.TrimRight(strings.TrimSpace(config.VaultURL), "/")
	config.AssetsAccessKey = strings.TrimSpace(config.AssetsAccessKey)
	config.AssetsSecretKey = strings.TrimSpace(config.AssetsSecretKey)
	config.AssetsProvider = strings.TrimSpace(config.AssetsProvider)
	return config
}

func validateFloorPlanAssetsConfig(config FloorPlanAssetsMigrationConfig) error {
	if config.Mode != "dry-run" && config.Mode != "live" {
		return fmt.Errorf("mode must be dry-run or live, got %q", config.Mode)
	}
	if config.MongoDBURI == "" && strings.TrimSpace(config.MongoDBHost) == "" {
		return errors.New("provide -mongodb-uri or -mongodb-host")
	}
	if config.HubDatabase == "" || strings.HasPrefix(config.HubDatabase, "-") {
		return errors.New("provide the Hub database with -mongodb-destination-database")
	}
	if config.VaultDatabase == "" || strings.HasPrefix(config.VaultDatabase, "-") {
		return errors.New("provide Vault's database with -mongodb-source-database")
	}
	if config.AssetsAccount == "" || strings.HasPrefix(config.AssetsAccount, "-") {
		return errors.New("provide the Vault assets account name with -assets-account")
	}
	if config.MoveInlineImages {
		if !strings.HasPrefix(config.VaultURL, "http://") && !strings.HasPrefix(config.VaultURL, "https://") {
			return errors.New("-move-inline-images needs Vault's API URL with -vault-url (e.g. https://vault.example.com/api)")
		}
		if config.AssetsAccessKey == "" || config.AssetsSecretKey == "" {
			return errors.New("-move-inline-images needs the assets account's keys in VAULT_ASSETS_ACCESS_KEY and VAULT_ASSETS_SECRET_KEY")
		}
	}
	return nil
}

// MigrateFloorPlanAssets runs the migrate-floor-plan-assets action.
func MigrateFloorPlanAssets(config FloorPlanAssetsMigrationConfig) error {
	config = normalizeFloorPlanAssetsConfig(config)
	if err := validateFloorPlanAssetsConfig(config); err != nil {
		return &floorPlanAssetsError{code: floorPlanAssetsExitUsage, err: err}
	}

	ctx := context.Background()
	var cancel context.CancelFunc
	if config.MigrationTimeoutMinutes > 0 {
		ctx, cancel = context.WithTimeout(ctx, time.Duration(config.MigrationTimeoutMinutes)*time.Minute)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	var db *database.DB
	if config.MongoDBURI != "" {
		db = database.NewMongoDBURI(config.MongoDBURI)
	} else {
		db = database.NewMongoDBHost(
			config.MongoDBHost,
			config.MongoDBPort,
			config.MongoDBDatabaseCredentials,
			config.MongoDBUsername,
			config.MongoDBPassword,
		)
	}
	hubClient := db.Client
	defer hubClient.Disconnect(context.Background())
	if err := hubClient.Ping(ctx, readpref.Primary()); err != nil {
		return &floorPlanAssetsError{code: floorPlanAssetsExitOperational, err: fmt.Errorf("MongoDB preflight failed: %w", err)}
	}

	// database.NewMongoDB keeps one client per process, so Vault's own
	// cluster gets a client of its own.
	vaultClient := hubClient
	if config.VaultMongoDBURI != "" {
		client, err := mongo.Connect(ctx, options.Client().ApplyURI(config.VaultMongoDBURI))
		if err != nil {
			return &floorPlanAssetsError{code: floorPlanAssetsExitOperational, err: fmt.Errorf("connect to Vault's MongoDB: %w", err)}
		}
		defer client.Disconnect(context.Background())
		if err := client.Ping(ctx, readpref.Primary()); err != nil {
			return &floorPlanAssetsError{code: floorPlanAssetsExitOperational, err: fmt.Errorf("Vault MongoDB preflight failed: %w", err)}
		}
		vaultClient = client
	}

	hubDB := hubClient.Database(config.HubDatabase)
	hub := mongoFloorPlanAssetsHub{
		sites: hubDB.Collection(floorPlanAssetsSitesCollection),
		users: hubDB.Collection(floorPlanAssetsUsersCollection),
	}
	vaultDB := vaultClient.Database(config.VaultDatabase)
	vault := mongoFloorPlanAssetsVault{
		media:    vaultDB.Collection(floorPlanAssetsMediaCollection),
		accounts: vaultDB.Collection(floorPlanAssetsAccountsCollection),
	}

	var uploader floorPlanAssetsUploader
	if config.MoveInlineImages {
		uploader = newVaultFloorPlanAssetsUploader(config)
	}
	report, runErr := runFloorPlanAssetsMigration(ctx, hub, vault, uploader, config)
	report.CompletedAt = time.Now().UTC().Format(time.RFC3339)
	if err := writeFloorPlanAssetsReport(report, config.ReportFile); err != nil {
		return &floorPlanAssetsError{code: floorPlanAssetsExitOperational, err: err}
	}
	if runErr != nil {
		return &floorPlanAssetsError{code: floorPlanAssetsExitOperational, err: runErr}
	}
	return nil
}

// assetsProviders checks the assets account and returns its providers.
func assetsProviders(accounts []floorPlanAssetsVaultAccount, name string) (map[string]bool, error) {
	if len(accounts) == 0 {
		return nil, fmt.Errorf("Vault has no account %q in its database (accounts defined in Vault's environment are not supported)", name)
	}
	providers := map[string]bool{}
	for _, account := range accounts {
		if !account.keepsFiles() {
			return nil, fmt.Errorf("Vault account %q would still delete its files: give it unlimited retention (Vault v1.7.30 and later) or a day limit of at least %d", name, floorPlanAssetsMinLimitDays)
		}
		if account.Directory != "*" {
			log.Printf("migrate-floor-plan-assets: warning: account %q has directory %q, not \"*\"; hub-api may fail to show a floor plan between its two writes\n", name, account.Directory)
		}
		for _, provider := range append([]string{account.Provider}, account.SecondaryProviders...) {
			if provider = strings.TrimSpace(provider); provider != "" {
				providers[provider] = true
			}
		}
	}
	return providers, nil
}

// planFloorPlanAsset decides what to do with one image, given the accounts
// of its media records in Vault.
func planFloorPlanAsset(ref floorPlanAssetRef, owners []string, assetsAccount string, providers map[string]bool) string {
	switch ref.Account {
	case "", floorPlanAssetsHubAccount:
	default:
		return floorPlanAssetsResultUnknownAccount
	}
	if !strings.HasPrefix(ref.File, floorPlanAssetsFilePrefix) {
		return floorPlanAssetsResultUnexpectedFile
	}
	if len(owners) == 0 {
		return floorPlanAssetsResultLost
	}
	vaultMove := false
	for _, owner := range owners {
		if owner != assetsAccount {
			vaultMove = true
		}
	}
	hubMove := ref.Account == ""
	if !hubMove && !vaultMove {
		return floorPlanAssetsResultAlreadyMoved
	}
	if !providers[ref.Provider] {
		return floorPlanAssetsResultOtherProvider
	}
	if !hubMove {
		return floorPlanAssetsResultMoveVaultOnly
	}
	return floorPlanAssetsResultMove
}

// runFloorPlanAssetsMigration moves the ownership of images already in
// Vault, then, with an uploader (-move-inline-images), uploads the images
// kept as data URLs; without one, it only counts those.
func runFloorPlanAssetsMigration(ctx context.Context, hub floorPlanAssetsHub, vault floorPlanAssetsVault, uploader floorPlanAssetsUploader, config FloorPlanAssetsMigrationConfig) (floorPlanAssetsReport, error) {
	live := config.Mode == "live"
	report := floorPlanAssetsReport{
		Mode:          config.Mode,
		HubDatabase:   config.HubDatabase,
		VaultDatabase: config.VaultDatabase,
		AssetsAccount: config.AssetsAccount,
		StartedAt:     time.Now().UTC().Format(time.RFC3339),
	}
	if live {
		report.Written = &floorPlanAssetsWrites{}
	}

	accounts, err := vault.Accounts(ctx, config.AssetsAccount)
	if err != nil {
		return report, fmt.Errorf("read Vault account %q: %w", config.AssetsAccount, err)
	}
	providers, err := assetsProviders(accounts, config.AssetsAccount)
	if err != nil {
		return report, err
	}

	refs, withoutVaultImage, err := hub.FloorPlans(ctx)
	if err != nil {
		return report, fmt.Errorf("read floor plans: %w", err)
	}
	report.WithoutVaultImage = withoutVaultImage

	for _, ref := range refs {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		report.FloorPlans++
		owners, err := vault.MediaOwners(ctx, ref.File, ref.Provider)
		if err != nil {
			return report, fmt.Errorf("read Vault media for %s: %w", ref.File, err)
		}
		result := planFloorPlanAsset(ref, owners, config.AssetsAccount, providers)
		switch result {
		case floorPlanAssetsResultAlreadyMoved:
			report.AlreadyMoved++
			continue
		case floorPlanAssetsResultLost:
			report.Lost++
		case floorPlanAssetsResultOtherProvider:
			report.OtherProvider++
		case floorPlanAssetsResultUnknownAccount:
			report.UnknownAccount++
		case floorPlanAssetsResultUnexpectedFile:
			report.UnexpectedFile++
		case floorPlanAssetsResultMove, floorPlanAssetsResultMoveVaultOnly:
			report.ToMove++
			if result == floorPlanAssetsResultMoveVaultOnly {
				report.ToMoveVaultOnly++
			}
			if live {
				result = moveFloorPlanAsset(ctx, hub, vault, ref, result, config.AssetsAccount, report.Written)
			}
		}
		logFloorPlanAsset(ref, result)
	}

	if err := runInlineFloorPlanImages(ctx, hub, vault, uploader, config, &report); err != nil {
		return report, err
	}

	if live && report.Written.Errors > 0 {
		return report, fmt.Errorf("%d floor plan(s) failed; re-run to retry", report.Written.Errors)
	}
	return report, nil
}

// moveFloorPlanAsset writes Hub, then Vault, and returns the outcome to log.
func moveFloorPlanAsset(ctx context.Context, hub floorPlanAssetsHub, vault floorPlanAssetsVault, ref floorPlanAssetRef, plan, assetsAccount string, written *floorPlanAssetsWrites) string {
	if plan == floorPlanAssetsResultMove {
		marked, err := hub.MarkAssets(ctx, ref)
		if err != nil {
			written.Errors++
			return "error: hub write failed: " + floorPlanAssetsErrorText(err)
		}
		if !marked {
			written.ChangedMeanwhile++
			return "changed-meanwhile"
		}
	}
	if _, err := vault.MoveMedia(ctx, ref.File, ref.Provider, assetsAccount); err != nil {
		written.Errors++
		return "error: vault write failed (hub already marked; re-run to finish): " + floorPlanAssetsErrorText(err)
	}
	written.Moved++
	return "moved"
}

// floorPlanAssetsErrorText keeps server error messages out of the log: they
// can echo document values.
func floorPlanAssetsErrorText(err error) string {
	var serverErr mongo.ServerError
	if errors.As(err, &serverErr) {
		return "server error"
	}
	return err.Error()
}

func logFloorPlanAsset(ref floorPlanAssetRef, result string) {
	log.Printf("migrate-floor-plan-assets: site %s floor plan %s file %s: %s\n",
		floorPlanAssetsID(ref.SiteID), floorPlanAssetsID(ref.FloorPlanID), ref.File, result)
}

func floorPlanAssetsID(id any) string {
	switch value := id.(type) {
	case nil:
		return "-"
	case primitive.ObjectID:
		return value.Hex()
	default:
		return fmt.Sprint(value)
	}
}

type mongoFloorPlanAssetsHub struct {
	sites *mongo.Collection
	users *mongo.Collection
}

type floorPlanAssetsSite struct {
	ID         any `bson:"_id"`
	FloorPlans []struct {
		ID         any `bson:"_id"`
		ImageAsset *struct {
			File     string `bson:"file"`
			Provider string `bson:"provider"`
			Account  string `bson:"account"`
		} `bson:"imageAsset"`
	} `bson:"floor_plans"`
}

func (hub mongoFloorPlanAssetsHub) FloorPlans(ctx context.Context) ([]floorPlanAssetRef, int64, error) {
	// Only the asset fields: an older floor plan keeps its image as a data
	// URL in the document, which this query must not load.
	cursor, err := hub.sites.Find(ctx,
		bson.M{"floor_plans.0": bson.M{"$exists": true}},
		options.Find().SetProjection(bson.M{
			"floor_plans._id":                 1,
			"floor_plans.imageAsset.file":     1,
			"floor_plans.imageAsset.provider": 1,
			"floor_plans.imageAsset.account":  1,
		}))
	if err != nil {
		return nil, 0, err
	}
	defer cursor.Close(ctx)

	var refs []floorPlanAssetRef
	var withoutVaultImage int64
	for cursor.Next(ctx) {
		var site floorPlanAssetsSite
		if err := cursor.Decode(&site); err != nil {
			return nil, 0, fmt.Errorf("decode site: %w", err)
		}
		for _, floorPlan := range site.FloorPlans {
			if floorPlan.ImageAsset == nil || floorPlan.ImageAsset.File == "" {
				withoutVaultImage++
				continue
			}
			refs = append(refs, floorPlanAssetRef{
				SiteID:      site.ID,
				FloorPlanID: floorPlan.ID,
				File:        floorPlan.ImageAsset.File,
				Provider:    floorPlan.ImageAsset.Provider,
				Account:     floorPlan.ImageAsset.Account,
			})
		}
	}
	return refs, withoutVaultImage, cursor.Err()
}

// floorPlanAssetsMarkFilter matches the site while one of its floor plans
// still holds the scanned image in the user's account (account missing,
// null or empty).
func floorPlanAssetsMarkFilter(ref floorPlanAssetRef) bson.M {
	return bson.M{
		"_id": ref.SiteID,
		"floor_plans": bson.M{"$elemMatch": bson.M{
			"imageAsset.file":     ref.File,
			"imageAsset.provider": ref.Provider,
			"imageAsset.account":  bson.M{"$in": bson.A{nil, ""}},
		}},
	}
}

func floorPlanAssetsMarkUpdate() bson.M {
	return bson.M{"$set": bson.M{"floor_plans.$.imageAsset.account": floorPlanAssetsHubAccount}}
}

func (hub mongoFloorPlanAssetsHub) MarkAssets(ctx context.Context, ref floorPlanAssetRef) (bool, error) {
	result, err := hub.sites.UpdateOne(ctx, floorPlanAssetsMarkFilter(ref), floorPlanAssetsMarkUpdate())
	if err != nil {
		return false, err
	}
	return result.MatchedCount == 1, nil
}

type mongoFloorPlanAssetsVault struct {
	media    *mongo.Collection
	accounts *mongo.Collection
}

func (vault mongoFloorPlanAssetsVault) Accounts(ctx context.Context, name string) ([]floorPlanAssetsVaultAccount, error) {
	// Projection without the keys.
	cursor, err := vault.accounts.Find(ctx, bson.M{"account": name}, options.Find().SetProjection(bson.M{
		"account":             1,
		"provider":            1,
		"secondary_providers": 1,
		"limit":               1,
		"unlimited_retention": 1,
		"directory":           1,
	}))
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	var accounts []floorPlanAssetsVaultAccount
	for cursor.Next(ctx) {
		var doc struct {
			Account            string   `bson:"account"`
			Provider           string   `bson:"provider"`
			SecondaryProviders []string `bson:"secondary_providers"`
			Limit              string   `bson:"limit"`
			UnlimitedRetention bool     `bson:"unlimited_retention"`
			Directory          string   `bson:"directory"`
		}
		if err := cursor.Decode(&doc); err != nil {
			return nil, fmt.Errorf("decode account: %w", err)
		}
		accounts = append(accounts, floorPlanAssetsVaultAccount{
			Name:               doc.Account,
			Provider:           doc.Provider,
			SecondaryProviders: doc.SecondaryProviders,
			Limit:              doc.Limit,
			UnlimitedRetention: doc.UnlimitedRetention,
			Directory:          doc.Directory,
		})
	}
	return accounts, cursor.Err()
}

func floorPlanAssetsMediaFilter(file, provider string) bson.M {
	return bson.M{"filename": file, "provider": provider}
}

func (vault mongoFloorPlanAssetsVault) MediaOwners(ctx context.Context, file, provider string) ([]string, error) {
	values, err := vault.media.Distinct(ctx, "account", floorPlanAssetsMediaFilter(file, provider))
	if err != nil {
		return nil, err
	}
	owners := make([]string, 0, len(values))
	for _, value := range values {
		name, _ := value.(string)
		owners = append(owners, name)
	}
	return owners, nil
}

func floorPlanAssetsMoveFilter(file, provider, account string) bson.M {
	filter := floorPlanAssetsMediaFilter(file, provider)
	filter["account"] = bson.M{"$ne": account}
	return filter
}

func (vault mongoFloorPlanAssetsVault) MoveMedia(ctx context.Context, file, provider, account string) (int64, error) {
	result, err := vault.media.UpdateMany(ctx,
		floorPlanAssetsMoveFilter(file, provider, account),
		bson.M{"$set": bson.M{"account": account}})
	if err != nil {
		return 0, err
	}
	return result.ModifiedCount, nil
}

func writeFloorPlanAssetsReport(report floorPlanAssetsReport, reportFile string) error {
	output, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal report: %w", err)
	}
	fmt.Println(string(output))
	if reportFile == "" {
		return nil
	}
	if err := os.WriteFile(reportFile, append(output, '\n'), 0o600); err != nil {
		return fmt.Errorf("write report: %w", err)
	}
	return nil
}
