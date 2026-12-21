package actions

import (
	"context"
	"errors"
	"strings"
	"testing"
)

const testAssetsAccount = "hub-assets"

type fakeFloorPlanAssetsMedia struct {
	file     string
	provider string
	account  string
}

type fakeFloorPlanAssetsStores struct {
	floorPlans        []floorPlanAssetRef
	withoutVaultImage int64
	media             []fakeFloorPlanAssetsMedia
	accounts          []floorPlanAssetsVaultAccount

	// beforeMark runs before each MarkAssets, to change Hub in between the
	// scan and the write.
	beforeMark func(ref floorPlanAssetRef)
	markErr    error
	moveErr    error

	marks int
	moves int

	// Data URL floor plans and their owners' scope.
	inline       []fakeFloorPlanInline
	scopes       map[string][2]string
	beforeSwap   func(ref floorPlanInlineRef)
	swaps        int
	inlineLoaded bool
}

type fakeFloorPlanInline struct {
	ref   floorPlanInlineRef
	asset *floorPlanInlineAsset
}

func (f *fakeFloorPlanAssetsStores) CountInlineImages(context.Context) (int64, error) {
	var n int64
	for _, plan := range f.inline {
		if plan.asset == nil {
			n++
		}
	}
	return n, nil
}

func (f *fakeFloorPlanAssetsStores) InlineFloorPlans(context.Context) ([]floorPlanInlineRef, error) {
	f.inlineLoaded = true
	var refs []floorPlanInlineRef
	for _, plan := range f.inline {
		if plan.asset == nil {
			refs = append(refs, plan.ref)
		}
	}
	return refs, nil
}

func (f *fakeFloorPlanAssetsStores) OwnerScope(_ context.Context, ownerID string) (string, string, error) {
	scope, ok := f.scopes[ownerID]
	if !ok {
		return "", "", errors.New("no such user")
	}
	return scope[0], scope[1], nil
}

func (f *fakeFloorPlanAssetsStores) ReplaceInlineImage(_ context.Context, ref floorPlanInlineRef, asset floorPlanInlineAsset) (bool, error) {
	if f.beforeSwap != nil {
		f.beforeSwap(ref)
	}
	for i := range f.inline {
		plan := &f.inline[i]
		if plan.ref.SiteID == ref.SiteID && plan.ref.FloorPlanID == ref.FloorPlanID && plan.ref.Image == ref.Image && plan.asset == nil {
			stored := asset
			plan.asset = &stored
			plan.ref.Image = ""
			f.swaps++
			return true, nil
		}
	}
	return false, nil
}

func (f *fakeFloorPlanAssetsStores) FloorPlans(context.Context) ([]floorPlanAssetRef, int64, error) {
	refs := make([]floorPlanAssetRef, len(f.floorPlans))
	copy(refs, f.floorPlans)
	return refs, f.withoutVaultImage, nil
}

func (f *fakeFloorPlanAssetsStores) MarkAssets(_ context.Context, ref floorPlanAssetRef) (bool, error) {
	if f.beforeMark != nil {
		f.beforeMark(ref)
	}
	if f.markErr != nil {
		return false, f.markErr
	}
	for i := range f.floorPlans {
		current := &f.floorPlans[i]
		if current.SiteID == ref.SiteID && current.File == ref.File && current.Provider == ref.Provider && current.Account == "" {
			current.Account = floorPlanAssetsHubAccount
			f.marks++
			return true, nil
		}
	}
	return false, nil
}

func (f *fakeFloorPlanAssetsStores) Accounts(_ context.Context, name string) ([]floorPlanAssetsVaultAccount, error) {
	var accounts []floorPlanAssetsVaultAccount
	for _, account := range f.accounts {
		if account.Name == name {
			accounts = append(accounts, account)
		}
	}
	return accounts, nil
}

func (f *fakeFloorPlanAssetsStores) MediaOwners(_ context.Context, file, provider string) ([]string, error) {
	var owners []string
	for _, media := range f.media {
		if media.file == file && media.provider == provider {
			owners = append(owners, media.account)
		}
	}
	return owners, nil
}

func (f *fakeFloorPlanAssetsStores) MoveMedia(_ context.Context, file, provider, account string) (int64, error) {
	if f.moveErr != nil {
		return 0, f.moveErr
	}
	var moved int64
	for i := range f.media {
		if f.media[i].file == file && f.media[i].provider == provider && f.media[i].account != account {
			f.media[i].account = account
			moved++
		}
	}
	f.moves++
	return moved, nil
}

func (f *fakeFloorPlanAssetsStores) mediaAccount(file string) string {
	for _, media := range f.media {
		if media.file == file {
			return media.account
		}
	}
	return ""
}

func (f *fakeFloorPlanAssetsStores) hubAccount(file string) string {
	for _, ref := range f.floorPlans {
		if ref.File == file {
			return ref.Account
		}
	}
	return ""
}

func floorPlanFile(name string) string {
	return "floor-plans/org/project/site/" + name + ".png"
}

func unlimitedAssetsAccount() floorPlanAssetsVaultAccount {
	return floorPlanAssetsVaultAccount{Name: testAssetsAccount, Provider: "provider-a", SecondaryProviders: []string{"provider-b"}, Limit: "30", UnlimitedRetention: true, Directory: "*"}
}

// newFloorPlanAssetsFixture covers each outcome: one image to move, one
// already moved, one Hub-marked image whose Vault record still sits in the
// user's account, one lost, one on another provider, one with an unknown
// account label and one outside floor-plans/.
func newFloorPlanAssetsFixture() *fakeFloorPlanAssetsStores {
	return &fakeFloorPlanAssetsStores{
		withoutVaultImage: 2,
		accounts:          []floorPlanAssetsVaultAccount{unlimitedAssetsAccount()},
		floorPlans: []floorPlanAssetRef{
			{SiteID: "site-1", FloorPlanID: "fp-1", File: floorPlanFile("move"), Provider: "provider-a"},
			{SiteID: "site-1", FloorPlanID: "fp-2", File: floorPlanFile("done"), Provider: "provider-a", Account: "assets"},
			{SiteID: "site-2", FloorPlanID: "fp-3", File: floorPlanFile("half"), Provider: "provider-b", Account: "assets"},
			{SiteID: "site-2", FloorPlanID: "fp-4", File: floorPlanFile("lost"), Provider: "provider-a"},
			{SiteID: "site-3", FloorPlanID: "fp-5", File: floorPlanFile("elsewhere"), Provider: "provider-c"},
			{SiteID: "site-3", FloorPlanID: "fp-6", File: floorPlanFile("unknown"), Provider: "provider-a", Account: "other"},
			{SiteID: "site-3", FloorPlanID: "fp-7", File: "recordings/clip.mp4", Provider: "provider-a"},
		},
		media: []fakeFloorPlanAssetsMedia{
			{file: floorPlanFile("move"), provider: "provider-a", account: "recordings"},
			{file: floorPlanFile("done"), provider: "provider-a", account: testAssetsAccount},
			{file: floorPlanFile("half"), provider: "provider-b", account: "recordings"},
			{file: floorPlanFile("elsewhere"), provider: "provider-c", account: "recordings"},
			{file: floorPlanFile("unknown"), provider: "provider-a", account: "recordings"},
			{file: "recordings/clip.mp4", provider: "provider-a", account: "recordings"},
		},
	}
}

func floorPlanAssetsTestConfig(mode string) FloorPlanAssetsMigrationConfig {
	return FloorPlanAssetsMigrationConfig{Mode: mode, HubDatabase: "Kerberos", VaultDatabase: "KerberosStorage", AssetsAccount: testAssetsAccount}
}

func TestFloorPlanAssetsDryRunChangesNothing(t *testing.T) {
	stores := newFloorPlanAssetsFixture()
	report, err := runFloorPlanAssetsMigration(context.Background(), stores, stores, nil, floorPlanAssetsTestConfig("dry-run"))
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if stores.marks != 0 || stores.moves != 0 {
		t.Fatalf("dry run wrote: %d marks, %d moves", stores.marks, stores.moves)
	}
	if report.Written != nil {
		t.Fatalf("dry run reported writes: %+v", report.Written)
	}
	want := floorPlanAssetsReport{FloorPlans: 7, WithoutVaultImage: 2, AlreadyMoved: 1, ToMove: 2, ToMoveVaultOnly: 1, Lost: 1, OtherProvider: 1, UnknownAccount: 1, UnexpectedFile: 1}
	if got := countsOnly(report); got != want {
		t.Fatalf("report = %+v, want %+v", got, want)
	}
}

func TestFloorPlanAssetsLiveMovesAndRepairs(t *testing.T) {
	stores := newFloorPlanAssetsFixture()
	report, err := runFloorPlanAssetsMigration(context.Background(), stores, stores, nil, floorPlanAssetsTestConfig("live"))
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if report.Written == nil || report.Written.Moved != 2 || report.Written.Errors != 0 || report.Written.ChangedMeanwhile != 0 {
		t.Fatalf("written = %+v", report.Written)
	}
	// Moved: Hub marked and Vault record given to the assets account.
	if got := stores.hubAccount(floorPlanFile("move")); got != "assets" {
		t.Fatalf("hub account of moved image = %q", got)
	}
	if got := stores.mediaAccount(floorPlanFile("move")); got != testAssetsAccount {
		t.Fatalf("vault account of moved image = %q", got)
	}
	// Repaired: only the Vault record moves.
	if got := stores.mediaAccount(floorPlanFile("half")); got != testAssetsAccount {
		t.Fatalf("vault account of repaired image = %q", got)
	}
	// Left alone.
	for _, name := range []string{"elsewhere", "unknown"} {
		if got := stores.mediaAccount(floorPlanFile(name)); got != "recordings" {
			t.Fatalf("vault account of %s = %q, want recordings", name, got)
		}
	}
	if got := stores.mediaAccount("recordings/clip.mp4"); got != "recordings" {
		t.Fatalf("a file outside floor-plans/ moved to %q", got)
	}
	if got := stores.hubAccount(floorPlanFile("lost")); got != "" {
		t.Fatalf("lost image was marked %q", got)
	}
	if got := stores.hubAccount(floorPlanFile("elsewhere")); got != "" {
		t.Fatalf("image on another provider was marked %q", got)
	}
}

func TestFloorPlanAssetsSecondRunChangesNothing(t *testing.T) {
	stores := newFloorPlanAssetsFixture()
	if _, err := runFloorPlanAssetsMigration(context.Background(), stores, stores, nil, floorPlanAssetsTestConfig("live")); err != nil {
		t.Fatalf("first run: %v", err)
	}
	marks, moves := stores.marks, stores.moves
	report, err := runFloorPlanAssetsMigration(context.Background(), stores, stores, nil, floorPlanAssetsTestConfig("live"))
	if err != nil {
		t.Fatalf("second run: %v", err)
	}
	if stores.marks != marks || stores.moves != moves {
		t.Fatalf("second run wrote: %d marks, %d moves", stores.marks-marks, stores.moves-moves)
	}
	if report.ToMove != 0 || report.AlreadyMoved != 3 || report.Written.Moved != 0 {
		t.Fatalf("second run report = %+v written %+v", report, report.Written)
	}
}

func TestFloorPlanAssetsImageReplacedMeanwhile(t *testing.T) {
	stores := newFloorPlanAssetsFixture()
	stores.floorPlans = stores.floorPlans[:1]
	stores.beforeMark = func(ref floorPlanAssetRef) {
		// The user uploads a new image after the scan.
		stores.floorPlans[0].File = floorPlanFile("replacement")
		stores.floorPlans[0].Account = "assets"
	}
	report, err := runFloorPlanAssetsMigration(context.Background(), stores, stores, nil, floorPlanAssetsTestConfig("live"))
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if report.Written.ChangedMeanwhile != 1 || report.Written.Moved != 0 {
		t.Fatalf("written = %+v", report.Written)
	}
	if stores.moves != 0 {
		t.Fatal("Vault record moved although the floor plan no longer uses the image")
	}
	if got := stores.mediaAccount(floorPlanFile("move")); got != "recordings" {
		t.Fatalf("old image's vault account = %q", got)
	}
}

func TestFloorPlanAssetsVaultFailureIsRepairedOnRerun(t *testing.T) {
	stores := newFloorPlanAssetsFixture()
	stores.floorPlans = stores.floorPlans[:1]
	stores.moveErr = errors.New("connection reset")
	report, err := runFloorPlanAssetsMigration(context.Background(), stores, stores, nil, floorPlanAssetsTestConfig("live"))
	if err == nil || !strings.Contains(err.Error(), "re-run") {
		t.Fatalf("err = %v, want a re-run hint", err)
	}
	if report.Written.Errors != 1 || stores.hubAccount(floorPlanFile("move")) != "assets" {
		t.Fatalf("written = %+v hub = %q", report.Written, stores.hubAccount(floorPlanFile("move")))
	}

	stores.moveErr = nil
	report, err = runFloorPlanAssetsMigration(context.Background(), stores, stores, nil, floorPlanAssetsTestConfig("live"))
	if err != nil {
		t.Fatalf("re-run: %v", err)
	}
	if report.ToMoveVaultOnly != 1 || report.Written.Moved != 1 {
		t.Fatalf("re-run report = %+v written %+v", report, report.Written)
	}
	if got := stores.mediaAccount(floorPlanFile("move")); got != testAssetsAccount {
		t.Fatalf("vault account after re-run = %q", got)
	}
}

func TestFloorPlanAssetsHubFailureLeavesVaultAlone(t *testing.T) {
	stores := newFloorPlanAssetsFixture()
	stores.floorPlans = stores.floorPlans[:1]
	stores.markErr = errors.New("not primary")
	report, err := runFloorPlanAssetsMigration(context.Background(), stores, stores, nil, floorPlanAssetsTestConfig("live"))
	if err == nil {
		t.Fatal("want an error")
	}
	if report.Written.Errors != 1 || stores.moves != 0 {
		t.Fatalf("written = %+v moves = %d", report.Written, stores.moves)
	}
}

func TestFloorPlanAssetsRefusesAccountThatDeletes(t *testing.T) {
	cases := map[string][]floorPlanAssetsVaultAccount{
		"missing":       nil,
		"30-day limit":  {{Name: testAssetsAccount, Provider: "provider-a", Limit: "30", Directory: "*"}},
		"empty limit":   {{Name: testAssetsAccount, Provider: "provider-a", Directory: "*"}},
		"one of two":    {unlimitedAssetsAccount(), {Name: testAssetsAccount, Provider: "provider-c", Limit: "60", Directory: "*"}},
		"not a number":  {{Name: testAssetsAccount, Provider: "provider-a", Limit: "forever", Directory: "*"}},
		"short on 3650": {{Name: testAssetsAccount, Provider: "provider-a", Limit: "3649", Directory: "*"}},
	}
	for name, accounts := range cases {
		t.Run(name, func(t *testing.T) {
			stores := newFloorPlanAssetsFixture()
			stores.accounts = accounts
			if _, err := runFloorPlanAssetsMigration(context.Background(), stores, stores, nil, floorPlanAssetsTestConfig("live")); err == nil {
				t.Fatal("want an error")
			}
			if stores.marks != 0 || stores.moves != 0 {
				t.Fatalf("wrote %d marks, %d moves", stores.marks, stores.moves)
			}
		})
	}
}

func TestFloorPlanAssetsAcceptsLongDayLimit(t *testing.T) {
	stores := newFloorPlanAssetsFixture()
	stores.accounts = []floorPlanAssetsVaultAccount{{Name: testAssetsAccount, Provider: "provider-a", SecondaryProviders: []string{"provider-b"}, Limit: "36500", Directory: "*"}}
	report, err := runFloorPlanAssetsMigration(context.Background(), stores, stores, nil, floorPlanAssetsTestConfig("live"))
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if report.Written.Moved != 2 {
		t.Fatalf("written = %+v", report.Written)
	}
}

func TestFloorPlanAssetsConfigValidation(t *testing.T) {
	valid := FloorPlanAssetsMigrationConfig{MongoDBURI: "mongodb://localhost", HubDatabase: "Kerberos", VaultDatabase: "KerberosStorage", AssetsAccount: testAssetsAccount}
	if err := validateFloorPlanAssetsConfig(normalizeFloorPlanAssetsConfig(valid)); err != nil {
		t.Fatalf("valid config: %v", err)
	}
	if got := normalizeFloorPlanAssetsConfig(valid).Mode; got != "dry-run" {
		t.Fatalf("default mode = %q", got)
	}
	broken := map[string]func(*FloorPlanAssetsMigrationConfig){
		"mode":           func(c *FloorPlanAssetsMigrationConfig) { c.Mode = "apply" },
		"connection":     func(c *FloorPlanAssetsMigrationConfig) { c.MongoDBURI = "" },
		"hub database":   func(c *FloorPlanAssetsMigrationConfig) { c.HubDatabase = "" },
		"vault database": func(c *FloorPlanAssetsMigrationConfig) { c.VaultDatabase = " " },
		"assets account": func(c *FloorPlanAssetsMigrationConfig) { c.AssetsAccount = "" },
		"flag as value":  func(c *FloorPlanAssetsMigrationConfig) { c.AssetsAccount = "-mode" },
	}
	for name, breakIt := range broken {
		config := valid
		breakIt(&config)
		if err := validateFloorPlanAssetsConfig(normalizeFloorPlanAssetsConfig(config)); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	err := MigrateFloorPlanAssets(FloorPlanAssetsMigrationConfig{Mode: "dry-run"})
	if FloorPlanAssetsMigrationExitCode(err) != floorPlanAssetsExitUsage {
		t.Fatalf("exit code = %d, want %d", FloorPlanAssetsMigrationExitCode(err), floorPlanAssetsExitUsage)
	}
}

func countsOnly(report floorPlanAssetsReport) floorPlanAssetsReport {
	return floorPlanAssetsReport{
		FloorPlans:        report.FloorPlans,
		WithoutVaultImage: report.WithoutVaultImage,
		AlreadyMoved:      report.AlreadyMoved,
		ToMove:            report.ToMove,
		ToMoveVaultOnly:   report.ToMoveVaultOnly,
		Lost:              report.Lost,
		OtherProvider:     report.OtherProvider,
		UnknownAccount:    report.UnknownAccount,
		UnexpectedFile:    report.UnexpectedFile,
	}
}
