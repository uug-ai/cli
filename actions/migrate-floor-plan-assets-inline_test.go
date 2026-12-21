package actions

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

var (
	testPNG  = append([]byte("\x89PNG\r\n\x1a\n"), []byte("floor plan pixels")...)
	testJPEG = append([]byte("\xff\xd8\xff\xe0"), []byte("floor plan pixels")...)
)

func dataURL(contentType string, data []byte) string {
	return "data:" + contentType + ";base64," + base64.StdEncoding.EncodeToString(data)
}

// fakeFloorPlanAssetsUploader stores uploads as media records of account.
type fakeFloorPlanAssetsUploader struct {
	stores    *fakeFloorPlanAssetsStores
	account   string
	provider  string
	uploads   []string
	deleted   []string
	uploadErr error
	data      map[string][]byte
}

func (u *fakeFloorPlanAssetsUploader) Upload(_ context.Context, directory, fileName, contentType string, data []byte) (string, string, error) {
	if u.uploadErr != nil {
		return "", "", u.uploadErr
	}
	file := directory + "/" + fileName
	u.uploads = append(u.uploads, file)
	if u.data == nil {
		u.data = map[string][]byte{}
	}
	u.data[file] = data
	u.stores.media = append(u.stores.media, fakeFloorPlanAssetsMedia{file: file, provider: u.provider, account: u.account})
	return file, u.provider, nil
}

func (u *fakeFloorPlanAssetsUploader) Delete(_ context.Context, file, provider string) error {
	u.deleted = append(u.deleted, file)
	kept := u.stores.media[:0]
	for _, media := range u.stores.media {
		if media.file != file || media.provider != provider {
			kept = append(kept, media)
		}
	}
	u.stores.media = kept
	return nil
}

type inlineFixture struct {
	stores   *fakeFloorPlanAssetsStores
	uploader *fakeFloorPlanAssetsUploader
	valid    floorPlanInlineRef
	jpeg     floorPlanInlineRef
	invalid  floorPlanInlineRef
	orphan   floorPlanInlineRef
}

// newInlineFixture: a valid PNG and JPEG, an image hub-api would refuse
// (GIF), and a valid image whose site owner no longer exists.
func newInlineFixture() inlineFixture {
	stores := &fakeFloorPlanAssetsStores{
		accounts: []floorPlanAssetsVaultAccount{unlimitedAssetsAccount()},
		scopes:   map[string][2]string{"owner-1": {"org-1", "project-1"}},
	}
	ref := func(owner, image string) floorPlanInlineRef {
		return floorPlanInlineRef{SiteID: primitive.NewObjectID(), FloorPlanID: primitive.NewObjectID(), OwnerID: owner, Image: image}
	}
	f := inlineFixture{
		stores:  stores,
		valid:   ref("owner-1", dataURL("image/png", testPNG)),
		jpeg:    ref("owner-1", dataURL("image/jpeg", testJPEG)),
		invalid: ref("owner-1", dataURL("image/gif", []byte("GIF89a"))),
		orphan:  ref("gone", dataURL("image/png", testPNG)),
	}
	for _, r := range []floorPlanInlineRef{f.valid, f.jpeg, f.invalid, f.orphan} {
		stores.inline = append(stores.inline, fakeFloorPlanInline{ref: r})
	}
	f.uploader = &fakeFloorPlanAssetsUploader{stores: stores, account: testAssetsAccount, provider: "provider-a"}
	return f
}

func (f inlineFixture) assetOf(ref floorPlanInlineRef) *floorPlanInlineAsset {
	for _, plan := range f.stores.inline {
		if plan.ref.FloorPlanID == ref.FloorPlanID {
			return plan.asset
		}
	}
	return nil
}

func inlineConfig(mode string) FloorPlanAssetsMigrationConfig {
	config := floorPlanAssetsTestConfig(mode)
	config.MoveInlineImages = true
	return config
}

func TestInlineImagesOnlyCountedWithoutTheFlag(t *testing.T) {
	f := newInlineFixture()
	report, err := runFloorPlanAssetsMigration(context.Background(), f.stores, f.stores, nil, floorPlanAssetsTestConfig("live"))
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if report.InlineImages != 4 || report.InlineToMove != 0 || report.Written.InlineMoved != 0 {
		t.Fatalf("report = %+v written %+v", report, report.Written)
	}
	if f.stores.inlineLoaded {
		t.Fatal("images were loaded without -move-inline-images")
	}
}

func TestInlineImagesDryRunUploadsNothing(t *testing.T) {
	f := newInlineFixture()
	report, err := runFloorPlanAssetsMigration(context.Background(), f.stores, f.stores, f.uploader, inlineConfig("dry-run"))
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if report.InlineImages != 4 || report.InlineToMove != 3 || report.InlineInvalid != 1 {
		t.Fatalf("report = %+v", report)
	}
	if len(f.uploader.uploads) != 0 || f.stores.swaps != 0 {
		t.Fatalf("dry run uploaded %d and swapped %d", len(f.uploader.uploads), f.stores.swaps)
	}
}

func TestInlineImagesLiveUploadsAndSwaps(t *testing.T) {
	f := newInlineFixture()
	report, err := runFloorPlanAssetsMigration(context.Background(), f.stores, f.stores, f.uploader, inlineConfig("live"))
	if err == nil || !strings.Contains(err.Error(), "re-run") {
		t.Fatalf("err = %v, want the re-run error for the orphaned owner", err)
	}
	w := report.Written
	if w.InlineMoved != 2 || w.Errors != 1 || report.InlineInvalid != 1 || w.InlineChangedMeanwhile != 0 {
		t.Fatalf("report = %+v written %+v", report, w)
	}

	asset := f.assetOf(f.valid)
	if asset == nil {
		t.Fatal("valid PNG was not swapped")
	}
	wantDir := fmt.Sprintf("floor-plans/org-1/project-1/%s/%s/", f.valid.SiteID.Hex(), f.valid.FloorPlanID.Hex())
	if !strings.HasPrefix(asset.File, wantDir) || !strings.HasSuffix(asset.File, ".png") {
		t.Fatalf("file = %q, want under %q with .png", asset.File, wantDir)
	}
	sum := sha256.Sum256(testPNG)
	if asset.Provider != "provider-a" || asset.ContentType != "image/png" || asset.Size != int64(len(testPNG)) || asset.SHA256 != fmt.Sprintf("%x", sum) {
		t.Fatalf("asset = %+v", asset)
	}
	if got := f.uploader.data[asset.File]; string(got) != string(testPNG) {
		t.Fatal("uploaded bytes differ from the decoded image")
	}
	if got := f.stores.mediaAccount(asset.File); got != testAssetsAccount {
		t.Fatalf("vault account of upload = %q", got)
	}
	if jpeg := f.assetOf(f.jpeg); jpeg == nil || !strings.HasSuffix(jpeg.File, ".jpg") || jpeg.ContentType != "image/jpeg" {
		t.Fatalf("jpeg asset = %+v", jpeg)
	}
	if f.assetOf(f.invalid) != nil || f.assetOf(f.orphan) != nil {
		t.Fatal("invalid image or orphaned site was swapped")
	}
	if len(f.uploader.uploads) != 2 {
		t.Fatalf("uploads = %v, want only the two swapped images", f.uploader.uploads)
	}
}

func TestInlineImagesSecondRunChangesNothing(t *testing.T) {
	f := newInlineFixture()
	f.stores.inline = f.stores.inline[:2]
	if _, err := runFloorPlanAssetsMigration(context.Background(), f.stores, f.stores, f.uploader, inlineConfig("live")); err != nil {
		t.Fatalf("first run: %v", err)
	}
	uploads := len(f.uploader.uploads)
	report, err := runFloorPlanAssetsMigration(context.Background(), f.stores, f.stores, f.uploader, inlineConfig("live"))
	if err != nil {
		t.Fatalf("second run: %v", err)
	}
	if len(f.uploader.uploads) != uploads || report.InlineImages != 0 || report.Written.InlineMoved != 0 {
		t.Fatalf("second run report = %+v written %+v uploads %d", report, report.Written, len(f.uploader.uploads)-uploads)
	}
}

func TestInlineImageChangedMeanwhileRemovesUpload(t *testing.T) {
	f := newInlineFixture()
	f.stores.inline = f.stores.inline[:1]
	f.stores.beforeSwap = func(floorPlanInlineRef) {
		// The user uploads a new image after the scan.
		f.stores.inline[0].ref.Image = dataURL("image/png", append(testPNG, 'x'))
	}
	report, err := runFloorPlanAssetsMigration(context.Background(), f.stores, f.stores, f.uploader, inlineConfig("live"))
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if report.Written.InlineChangedMeanwhile != 1 || report.Written.InlineMoved != 0 {
		t.Fatalf("written = %+v", report.Written)
	}
	if len(f.uploader.deleted) != 1 || f.uploader.deleted[0] != f.uploader.uploads[0] {
		t.Fatalf("deleted = %v, uploads = %v", f.uploader.deleted, f.uploader.uploads)
	}
	if f.stores.mediaAccount(f.uploader.uploads[0]) != "" {
		t.Fatal("upload still in Vault")
	}
}

func TestInlineImageInWrongAccountStopsTheRun(t *testing.T) {
	f := newInlineFixture()
	f.uploader.account = "recordings" // keys of another account
	report, err := runFloorPlanAssetsMigration(context.Background(), f.stores, f.stores, f.uploader, inlineConfig("live"))
	if err == nil || !strings.Contains(err.Error(), "VAULT_ASSETS_ACCESS_KEY") {
		t.Fatalf("err = %v, want a keys error", err)
	}
	if len(f.uploader.uploads) != 1 || len(f.uploader.deleted) != 1 {
		t.Fatalf("uploads %v deleted %v: want one upload, removed again", f.uploader.uploads, f.uploader.deleted)
	}
	if f.stores.swaps != 0 || report.Written.InlineMoved != 0 {
		t.Fatalf("swapped %d", f.stores.swaps)
	}
}

func TestInlineImageUploadFailureLeavesSiteAlone(t *testing.T) {
	f := newInlineFixture()
	f.stores.inline = f.stores.inline[:1]
	f.uploader.uploadErr = errors.New("vault upload: status 400")
	report, err := runFloorPlanAssetsMigration(context.Background(), f.stores, f.stores, f.uploader, inlineConfig("live"))
	if err == nil || report.Written.Errors != 1 || f.stores.swaps != 0 {
		t.Fatalf("err = %v written = %+v swaps = %d", err, report.Written, f.stores.swaps)
	}
}

func TestDecodeFloorPlanInlineImage(t *testing.T) {
	if image, err := decodeFloorPlanInlineImage(dataURL("image/png", testPNG)); err != nil || image.Extension != ".png" || string(image.Data) != string(testPNG) {
		t.Fatalf("png = %+v, %v", image, err)
	}
	if image, err := decodeFloorPlanInlineImage(dataURL("image/jpeg", testJPEG)); err != nil || image.Extension != ".jpg" {
		t.Fatalf("jpeg = %+v, %v", image, err)
	}
	big := append([]byte("\x89PNG\r\n\x1a\n"), make([]byte, floorPlanInlineMaxBytes)...)
	for name, url := range map[string]string{
		"gif":            dataURL("image/gif", []byte("GIF89a")),
		"declared png":   dataURL("image/png", testJPEG),
		"bad base64":     "data:image/png;base64,***",
		"empty":          "data:image/png;base64,",
		"no comma":       "data:image/png;base64",
		"over 10 MiB":    dataURL("image/png", big),
		"not a data url": "https://example.com/plan.png",
	} {
		if _, err := decodeFloorPlanInlineImage(url); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
}

func TestInlineConfigValidation(t *testing.T) {
	base := FloorPlanAssetsMigrationConfig{MongoDBURI: "mongodb://localhost", HubDatabase: "Kerberos", VaultDatabase: "KerberosStorage", AssetsAccount: testAssetsAccount, MoveInlineImages: true,
		VaultURL: "https://vault.example.com/api/", AssetsAccessKey: "access", AssetsSecretKey: "secret"}
	config := normalizeFloorPlanAssetsConfig(base)
	if err := validateFloorPlanAssetsConfig(config); err != nil {
		t.Fatalf("valid: %v", err)
	}
	if config.VaultURL != "https://vault.example.com/api" {
		t.Fatalf("vault url = %q", config.VaultURL)
	}
	for name, breakIt := range map[string]func(*FloorPlanAssetsMigrationConfig){
		"no vault url": func(c *FloorPlanAssetsMigrationConfig) { c.VaultURL = "" },
		"not a url":    func(c *FloorPlanAssetsMigrationConfig) { c.VaultURL = "vault.example.com" },
		"no access":    func(c *FloorPlanAssetsMigrationConfig) { c.AssetsAccessKey = " " },
		"no secret":    func(c *FloorPlanAssetsMigrationConfig) { c.AssetsSecretKey = "" },
	} {
		broken := base
		breakIt(&broken)
		if err := validateFloorPlanAssetsConfig(normalizeFloorPlanAssetsConfig(broken)); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	base.MoveInlineImages = false
	base.VaultURL, base.AssetsAccessKey, base.AssetsSecretKey = "", "", ""
	if err := validateFloorPlanAssetsConfig(normalizeFloorPlanAssetsConfig(base)); err != nil {
		t.Fatalf("without the flag nothing else is needed: %v", err)
	}
}

func TestVaultUploaderRequests(t *testing.T) {
	var gotUpload, gotDelete http.Header
	var body []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/storage/file":
			gotUpload = r.Header.Clone()
			body, _ = io.ReadAll(r.Body)
			json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{
				"fileName": r.Header.Get("X-Kerberos-Storage-FileName"), "directory": r.Header.Get("X-Kerberos-Storage-Directory"), "provider": "unas-assets",
			}})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/storage":
			gotDelete = r.Header.Clone()
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"message":"Storage provider could not be found."}`)
		}
	}))
	defer server.Close()

	uploader := newVaultFloorPlanAssetsUploader(normalizeFloorPlanAssetsConfig(FloorPlanAssetsMigrationConfig{
		VaultURL: server.URL + "/api/", AssetsAccessKey: "access", AssetsSecretKey: "secret", AssetsProvider: "unas-assets",
	}))
	file, provider, err := uploader.Upload(context.Background(), "floor-plans/o/p/s/f", "x.png", "image/png", testPNG)
	if err != nil || file != "floor-plans/o/p/s/f/x.png" || provider != "unas-assets" {
		t.Fatalf("Upload = %q, %q, %v", file, provider, err)
	}
	for header, want := range map[string]string{
		"X-Kerberos-Storage-AccessKey":       "access",
		"X-Kerberos-Storage-SecretAccessKey": "secret",
		"X-Kerberos-Storage-FileName":        "x.png",
		"X-Kerberos-Storage-Directory":       "floor-plans/o/p/s/f",
		"X-Kerberos-Storage-Provider":        "unas-assets",
		"Content-Type":                       "image/png",
	} {
		if got := gotUpload.Get(header); got != want {
			t.Errorf("upload %s = %q, want %q", header, got, want)
		}
	}
	if string(body) != string(testPNG) {
		t.Fatal("upload body differs")
	}
	if err := uploader.Delete(context.Background(), file, provider); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if gotDelete.Get("X-Kerberos-Storage-FileName") != file || gotDelete.Get("X-Kerberos-Storage-Provider") != provider || gotDelete.Get("X-Kerberos-Storage-AccessKey") != "access" {
		t.Fatalf("delete headers = %v", gotDelete)
	}

	broken := newVaultFloorPlanAssetsUploader(FloorPlanAssetsMigrationConfig{VaultURL: server.URL + "/elsewhere", AssetsAccessKey: "a", AssetsSecretKey: "b"})
	if _, _, err := broken.Upload(context.Background(), "d", "f.png", "image/png", testPNG); err == nil || !strings.Contains(err.Error(), "status 400") {
		t.Fatalf("error status: %v", err)
	}
}

func TestMongoInlineReplaceIsConditional(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("replace", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 1}))
		ref := floorPlanInlineRef{SiteID: primitive.NewObjectID(), FloorPlanID: primitive.NewObjectID(), Image: dataURL("image/png", testPNG)}
		asset := floorPlanInlineAsset{File: "floor-plans/a/b/c/d/e.png", Provider: "unas-assets", ContentType: "image/png", Size: 25, SHA256: "abc"}
		ok, err := mongoFloorPlanAssetsHub{sites: mt.Coll}.ReplaceInlineImage(context.Background(), ref, asset)
		if err != nil || !ok {
			mt.Fatalf("ReplaceInlineImage = %v, %v", ok, err)
		}
		q, u, multi := decodeFloorPlanAssetsUpdate(mt, floorPlanAssetsCommands(mt)[0].Command)
		if multi || q["_id"] != ref.SiteID {
			mt.Fatalf("filter = %v multi = %v", q, multi)
		}
		elem := q["floor_plans"].(bson.M)["$elemMatch"].(bson.M)
		if elem["_id"] != ref.FloorPlanID || elem["image"] != ref.Image || !reflect.DeepEqual(elem["imageAsset"], bson.M{"$exists": false}) {
			mt.Fatalf("elemMatch = %v", elem)
		}
		set := u["$set"].(bson.M)["floor_plans.$.imageAsset"].(bson.M)
		want := bson.M{"file": asset.File, "provider": asset.Provider, "contentType": "image/png", "size": int64(25), "sha256": "abc", "account": "assets"}
		if !reflect.DeepEqual(set, want) {
			mt.Fatalf("imageAsset = %v, want %v", set, want)
		}
		if !reflect.DeepEqual(u["$unset"], bson.M{"floor_plans.$.image": ""}) {
			mt.Fatalf("unset = %v", u["$unset"])
		}
	})
}

func TestMongoOwnerScope(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	org, project, owner, master := primitive.NewObjectID(), primitive.NewObjectID(), primitive.NewObjectID(), primitive.NewObjectID()
	ns := func(mt *mtest.T) string { return mt.DB.Name() + "." + mt.Coll.Name() }
	mt.Run("organisation and project", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateCursorResponse(0, ns(mt), mtest.FirstBatch, bson.D{{Key: "_id", Value: owner}, {Key: "organisationId", Value: org}, {Key: "projectId", Value: project}}))
		o, p, err := mongoFloorPlanAssetsHub{users: mt.Coll}.OwnerScope(context.Background(), owner.Hex())
		if err != nil || o != org.Hex() || p != project.Hex() {
			mt.Fatalf("scope = %s/%s, %v", o, p, err)
		}
	})
	mt.Run("master account", func(mt *mtest.T) {
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, ns(mt), mtest.FirstBatch, bson.D{{Key: "_id", Value: owner}, {Key: "user_id", Value: master.Hex()}}),
			mtest.CreateCursorResponse(0, ns(mt), mtest.FirstBatch, bson.D{{Key: "_id", Value: master}}),
		)
		o, p, err := mongoFloorPlanAssetsHub{users: mt.Coll}.OwnerScope(context.Background(), owner.Hex())
		if err != nil || o != master.Hex() || p != master.Hex() {
			mt.Fatalf("scope = %s/%s, %v", o, p, err)
		}
	})
	mt.Run("own id", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateCursorResponse(0, ns(mt), mtest.FirstBatch, bson.D{{Key: "_id", Value: owner}}))
		o, p, err := mongoFloorPlanAssetsHub{users: mt.Coll}.OwnerScope(context.Background(), owner.Hex())
		if err != nil || o != owner.Hex() || p != owner.Hex() {
			mt.Fatalf("scope = %s/%s, %v", o, p, err)
		}
	})
	mt.Run("not an id", func(mt *mtest.T) {
		if _, _, err := (mongoFloorPlanAssetsHub{users: mt.Coll}).OwnerScope(context.Background(), "admin"); err == nil {
			mt.Fatal("want an error")
		}
	})
}

func TestMongoCountInlineImages(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("count", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateCursorResponse(0, mt.DB.Name()+"."+mt.Coll.Name(), mtest.FirstBatch, bson.D{{Key: "n", Value: int64(13)}}))
		n, err := mongoFloorPlanAssetsHub{sites: mt.Coll}.CountInlineImages(context.Background())
		if err != nil || n != 13 {
			mt.Fatalf("count = %d, %v", n, err)
		}
		var command struct {
			Pipeline []bson.M `bson:"pipeline"`
		}
		bson.Unmarshal(floorPlanAssetsCommands(mt)[0].Command, &command)
		for _, stage := range command.Pipeline {
			if _, ok := stage["$project"]; ok {
				mt.Fatal("count must not project the images")
			}
		}
		if _, ok := command.Pipeline[len(command.Pipeline)-1]["$count"]; !ok {
			mt.Fatalf("pipeline = %v", command.Pipeline)
		}
	})
}
