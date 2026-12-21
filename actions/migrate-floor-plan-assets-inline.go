package actions

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"path"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// Floor plans saved before Hub stored floor plan images in Vault keep the
// image as a data URL in the site document. With -move-inline-images the
// action uploads each one to the assets account the way hub-api uploads a
// new image, checks in Vault's database that the file landed in the assets
// account, and then swaps the data URL for the asset, only while the floor
// plan still holds that exact image. If it changed meanwhile, the upload is
// deleted again.

// floorPlanInlineMaxBytes is hub-api's limit for a floor plan image.
const floorPlanInlineMaxBytes = 10 * 1024 * 1024

const floorPlanAssetsResultMoveInline = "move-inline"

type floorPlanInlineRef struct {
	SiteID      primitive.ObjectID
	FloorPlanID primitive.ObjectID
	OwnerID     string
	Image       string
}

// floorPlanInlineAsset is the imageAsset hub-api stores for an upload.
type floorPlanInlineAsset struct {
	File        string
	Provider    string
	ContentType string
	Size        int64
	SHA256      string
}

type floorPlanInlineImage struct {
	Data        []byte
	ContentType string
	Extension   string
}

type floorPlanAssetsUploader interface {
	Upload(ctx context.Context, directory, fileName, contentType string, data []byte) (file, provider string, err error)
	Delete(ctx context.Context, file, provider string) error
}

// decodeFloorPlanInlineImage applies hub-api's checks for a data URL image:
// PNG or JPEG, declared and detected types agree, at most 10 MiB.
func decodeFloorPlanInlineImage(dataURL string) (floorPlanInlineImage, error) {
	header, encoded, found := strings.Cut(dataURL, ",")
	if !found {
		return floorPlanInlineImage{}, fmt.Errorf("not a base64 data URL")
	}
	var declared, extension string
	switch header {
	case "data:image/png;base64":
		declared, extension = "image/png", ".png"
	case "data:image/jpeg;base64":
		declared, extension = "image/jpeg", ".jpg"
	default:
		return floorPlanInlineImage{}, fmt.Errorf("not a PNG or JPEG data URL")
	}
	if base64.StdEncoding.DecodedLen(len(encoded)) > floorPlanInlineMaxBytes {
		return floorPlanInlineImage{}, fmt.Errorf("image exceeds 10 MiB")
	}
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(data) == 0 {
		return floorPlanInlineImage{}, fmt.Errorf("invalid base64 data")
	}
	if len(data) > floorPlanInlineMaxBytes {
		return floorPlanInlineImage{}, fmt.Errorf("image exceeds 10 MiB")
	}
	if detected := http.DetectContentType(data); detected != declared {
		return floorPlanInlineImage{}, fmt.Errorf("content is %s, not %s", detected, declared)
	}
	return floorPlanInlineImage{Data: data, ContentType: declared, Extension: extension}, nil
}

func runInlineFloorPlanImages(ctx context.Context, hub floorPlanAssetsHub, vault floorPlanAssetsVault, uploader floorPlanAssetsUploader, config FloorPlanAssetsMigrationConfig, report *floorPlanAssetsReport) error {
	if uploader == nil {
		count, err := hub.CountInlineImages(ctx)
		if err != nil {
			return fmt.Errorf("count data URL floor plan images: %w", err)
		}
		report.InlineImages = count
		if count > 0 {
			log.Printf("migrate-floor-plan-assets: %d floor plan image(s) are data URLs in the site document; add -move-inline-images to move them too\n", count)
		}
		return nil
	}

	refs, err := hub.InlineFloorPlans(ctx)
	if err != nil {
		return fmt.Errorf("read data URL floor plan images: %w", err)
	}
	live := config.Mode == "live"
	for _, ref := range refs {
		if err := ctx.Err(); err != nil {
			return err
		}
		report.InlineImages++
		image, err := decodeFloorPlanInlineImage(ref.Image)
		if err != nil {
			report.InlineInvalid++
			logFloorPlanInline(ref, "", "invalid: "+err.Error())
			continue
		}
		report.InlineToMove++
		if !live {
			logFloorPlanInline(ref, "", floorPlanAssetsResultMoveInline)
			continue
		}
		file, result, err := moveFloorPlanInlineImage(ctx, hub, vault, uploader, config.AssetsAccount, ref, image, report.Written)
		logFloorPlanInline(ref, file, result)
		if err != nil {
			// Wrong account or provider: every further upload would go the
			// same way.
			return err
		}
	}
	return nil
}

// moveFloorPlanInlineImage uploads one image and swaps it in. The returned
// error stops the run; per floor plan failures only count as errors.
func moveFloorPlanInlineImage(ctx context.Context, hub floorPlanAssetsHub, vault floorPlanAssetsVault, uploader floorPlanAssetsUploader, assetsAccount string, ref floorPlanInlineRef, image floorPlanInlineImage, written *floorPlanAssetsWrites) (string, string, error) {
	organisation, project, err := hub.OwnerScope(ctx, ref.OwnerID)
	if err != nil {
		written.Errors++
		return "", "error: resolve the site owner: " + floorPlanAssetsErrorText(err), nil
	}
	directory := path.Join(floorPlanAssetsFilePrefix, organisation, project, ref.SiteID.Hex(), ref.FloorPlanID.Hex())
	fileName := primitive.NewObjectID().Hex() + image.Extension
	file, provider, err := uploader.Upload(ctx, directory, fileName, image.ContentType, image.Data)
	if err != nil {
		written.Errors++
		return "", "error: upload: " + err.Error(), nil
	}

	owners, err := vault.MediaOwners(ctx, file, provider)
	if err != nil {
		written.Errors++
		removeFloorPlanInlineUpload(ctx, uploader, file, provider)
		return file, "error: check the upload in Vault: " + floorPlanAssetsErrorText(err), nil
	}
	if len(owners) != 1 || owners[0] != assetsAccount {
		written.Errors++
		removeFloorPlanInlineUpload(ctx, uploader, file, provider)
		return file, "error: upload landed outside the assets account",
			fmt.Errorf("the upload landed in Vault account(s) %q, not %q: VAULT_ASSETS_ACCESS_KEY and VAULT_ASSETS_SECRET_KEY must be the keys of -assets-account", owners, assetsAccount)
	}

	sum := sha256.Sum256(image.Data)
	asset := floorPlanInlineAsset{
		File:        file,
		Provider:    provider,
		ContentType: image.ContentType,
		Size:        int64(len(image.Data)),
		SHA256:      fmt.Sprintf("%x", sum),
	}
	replaced, err := hub.ReplaceInlineImage(ctx, ref, asset)
	if err != nil {
		written.Errors++
		removeFloorPlanInlineUpload(ctx, uploader, file, provider)
		return file, "error: hub write failed: " + floorPlanAssetsErrorText(err), nil
	}
	if !replaced {
		written.InlineChangedMeanwhile++
		removeFloorPlanInlineUpload(ctx, uploader, file, provider)
		return file, "changed-meanwhile (upload removed)", nil
	}
	written.InlineMoved++
	return file, "moved", nil
}

func removeFloorPlanInlineUpload(ctx context.Context, uploader floorPlanAssetsUploader, file, provider string) {
	if err := uploader.Delete(ctx, file, provider); err != nil {
		log.Printf("migrate-floor-plan-assets: could not remove upload %s from Vault, delete it by hand: %v\n", file, err)
	}
}

func logFloorPlanInline(ref floorPlanInlineRef, file, result string) {
	if file == "" {
		file = "-"
	}
	log.Printf("migrate-floor-plan-assets: site %s floor plan %s data URL image (%d characters) -> %s: %s\n",
		ref.SiteID.Hex(), ref.FloorPlanID.Hex(), len(ref.Image), file, result)
}

// floorPlanAssetsInlineMatch matches floor plans whose image is a data URL
// and that have no asset.
func floorPlanAssetsInlineMatch() bson.M {
	return bson.M{
		"floor_plans.image":      bson.M{"$regex": "^data:"},
		"floor_plans.imageAsset": bson.M{"$exists": false},
	}
}

func (hub mongoFloorPlanAssetsHub) CountInlineImages(ctx context.Context) (int64, error) {
	cursor, err := hub.sites.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.M{"floor_plans.image": bson.M{"$regex": "^data:"}}}},
		{{Key: "$unwind", Value: "$floor_plans"}},
		{{Key: "$match", Value: floorPlanAssetsInlineMatch()}},
		{{Key: "$count", Value: "n"}},
	})
	if err != nil {
		return 0, err
	}
	defer cursor.Close(ctx)
	var rows []struct {
		N int64 `bson:"n"`
	}
	if err := cursor.All(ctx, &rows); err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, nil
	}
	return rows[0].N, nil
}

func (hub mongoFloorPlanAssetsHub) InlineFloorPlans(ctx context.Context) ([]floorPlanInlineRef, error) {
	cursor, err := hub.sites.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.M{"floor_plans.image": bson.M{"$regex": "^data:"}}}},
		{{Key: "$unwind", Value: "$floor_plans"}},
		{{Key: "$match", Value: floorPlanAssetsInlineMatch()}},
		{{Key: "$project", Value: bson.M{"user_id": 1, "floor_plans._id": 1, "floor_plans.image": 1}}},
	}, options.Aggregate().SetBatchSize(1))
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	var refs []floorPlanInlineRef
	for cursor.Next(ctx) {
		var row struct {
			ID         primitive.ObjectID `bson:"_id"`
			UserID     string             `bson:"user_id"`
			FloorPlans struct {
				ID    primitive.ObjectID `bson:"_id"`
				Image string             `bson:"image"`
			} `bson:"floor_plans"`
		}
		if err := cursor.Decode(&row); err != nil {
			return nil, fmt.Errorf("decode site: %w", err)
		}
		if row.FloorPlans.ID.IsZero() {
			log.Printf("migrate-floor-plan-assets: site %s has a data URL floor plan without an id; skipped\n", row.ID.Hex())
			continue
		}
		refs = append(refs, floorPlanInlineRef{SiteID: row.ID, FloorPlanID: row.FloorPlans.ID, OwnerID: row.UserID, Image: row.FloorPlans.Image})
	}
	return refs, cursor.Err()
}

// OwnerScope follows hub-api's GetOrganisationObjectId and
// ResolveEffectiveProjectId for the site's owner: the owner's organisation,
// else its master account's organisation or id, else the owner's id; the
// project defaults to the organisation.
func (hub mongoFloorPlanAssetsHub) OwnerScope(ctx context.Context, ownerID string) (string, string, error) {
	type user struct {
		ID             primitive.ObjectID `bson:"_id"`
		OrganisationID primitive.ObjectID `bson:"organisationId"`
		ProjectID      primitive.ObjectID `bson:"projectId"`
		MasterAccount  string             `bson:"user_id"`
	}
	find := func(id string) (user, error) {
		objectID, err := primitive.ObjectIDFromHex(id)
		if err != nil {
			return user{}, fmt.Errorf("user id %q is not an ObjectID", id)
		}
		var found user
		err = hub.users.FindOne(ctx, bson.M{"_id": objectID},
			options.FindOne().SetProjection(bson.M{"organisationId": 1, "projectId": 1, "user_id": 1})).Decode(&found)
		return found, err
	}
	owner, err := find(ownerID)
	if err != nil {
		return "", "", err
	}
	organisation := owner.OrganisationID
	if organisation.IsZero() && owner.MasterAccount != "" {
		if master, err := find(owner.MasterAccount); err == nil {
			organisation = master.OrganisationID
			if organisation.IsZero() {
				organisation = master.ID
			}
		}
	}
	if organisation.IsZero() {
		organisation = owner.ID
	}
	project := owner.ProjectID
	if project.IsZero() {
		project = organisation
	}
	return organisation.Hex(), project.Hex(), nil
}

func floorPlanAssetsInlineReplaceFilter(ref floorPlanInlineRef) bson.M {
	return bson.M{
		"_id": ref.SiteID,
		"floor_plans": bson.M{"$elemMatch": bson.M{
			"_id":        ref.FloorPlanID,
			"image":      ref.Image,
			"imageAsset": bson.M{"$exists": false},
		}},
	}
}

// floorPlanAssetsInlineReplaceUpdate stores the asset as hub-api does: the
// imageAsset fields in its order, and no image field.
func floorPlanAssetsInlineReplaceUpdate(asset floorPlanInlineAsset) bson.M {
	return bson.M{
		"$set": bson.M{"floor_plans.$.imageAsset": bson.D{
			{Key: "file", Value: asset.File},
			{Key: "provider", Value: asset.Provider},
			{Key: "contentType", Value: asset.ContentType},
			{Key: "size", Value: asset.Size},
			{Key: "sha256", Value: asset.SHA256},
			{Key: "account", Value: floorPlanAssetsHubAccount},
		}},
		"$unset": bson.M{"floor_plans.$.image": ""},
	}
}

func (hub mongoFloorPlanAssetsHub) ReplaceInlineImage(ctx context.Context, ref floorPlanInlineRef, asset floorPlanInlineAsset) (bool, error) {
	result, err := hub.sites.UpdateOne(ctx, floorPlanAssetsInlineReplaceFilter(ref), floorPlanAssetsInlineReplaceUpdate(asset))
	if err != nil {
		return false, err
	}
	return result.MatchedCount == 1, nil
}

// vaultFloorPlanAssetsUploader talks to Vault's API with the assets keys,
// with the same requests hub-api sends.
type vaultFloorPlanAssetsUploader struct {
	client    *http.Client
	url       string
	accessKey string
	secretKey string
	provider  string
}

func newVaultFloorPlanAssetsUploader(config FloorPlanAssetsMigrationConfig) *vaultFloorPlanAssetsUploader {
	return &vaultFloorPlanAssetsUploader{
		client:    &http.Client{Timeout: 120 * time.Second},
		url:       config.VaultURL,
		accessKey: config.AssetsAccessKey,
		secretKey: config.AssetsSecretKey,
		provider:  config.AssetsProvider,
	}
}

func (uploader *vaultFloorPlanAssetsUploader) request(ctx context.Context, method, endpoint string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, uploader.url+endpoint, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Kerberos-Storage-AccessKey", uploader.accessKey)
	req.Header.Set("X-Kerberos-Storage-SecretAccessKey", uploader.secretKey)
	return req, nil
}

func (uploader *vaultFloorPlanAssetsUploader) Upload(ctx context.Context, directory, fileName, contentType string, data []byte) (string, string, error) {
	req, err := uploader.request(ctx, http.MethodPost, "/storage/file", bytes.NewReader(data))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("X-Kerberos-Storage-FileName", fileName)
	req.Header.Set("X-Kerberos-Storage-Directory", directory)
	if uploader.provider != "" {
		req.Header.Set("X-Kerberos-Storage-Provider", uploader.provider)
	}
	resp, err := uploader.client.Do(req)
	if err != nil {
		return "", "", fmt.Errorf("vault upload: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", "", fmt.Errorf("vault upload: status %d (%s)", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var response struct {
		Data struct {
			FileName  string `json:"fileName"`
			Directory string `json:"directory"`
			Provider  string `json:"provider"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&response); err != nil {
		return "", "", fmt.Errorf("decode vault upload response: %w", err)
	}
	if response.Data.Directory == "" || response.Data.FileName == "" || response.Data.Provider == "" {
		return "", "", fmt.Errorf("vault upload response is missing object metadata")
	}
	return path.Join(response.Data.Directory, response.Data.FileName), response.Data.Provider, nil
}

func (uploader *vaultFloorPlanAssetsUploader) Delete(ctx context.Context, file, provider string) error {
	req, err := uploader.request(ctx, http.MethodDelete, "/storage", nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-Kerberos-Storage-FileName", file)
	req.Header.Set("X-Kerberos-Storage-Provider", provider)
	resp, err := uploader.client.Do(req)
	if err != nil {
		return fmt.Errorf("vault delete: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("vault delete: status %d (%s)", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}
