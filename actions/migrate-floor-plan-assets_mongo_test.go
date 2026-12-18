package actions

import (
	"context"
	"reflect"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

type floorPlanAssetsCommand struct {
	Name    string
	Command bson.Raw
}

func floorPlanAssetsCommands(mt *mtest.T) []floorPlanAssetsCommand {
	var commands []floorPlanAssetsCommand
	for _, event := range mt.GetAllStartedEvents() {
		commands = append(commands, floorPlanAssetsCommand{Name: event.CommandName, Command: event.Command})
	}
	return commands
}

func decodeFloorPlanAssetsUpdate(mt *mtest.T, command bson.Raw) (bson.M, bson.M, bool) {
	var update struct {
		Updates []struct {
			Q     bson.M `bson:"q"`
			U     bson.M `bson:"u"`
			Multi bool   `bson:"multi"`
		} `bson:"updates"`
	}
	if err := bson.Unmarshal(command, &update); err != nil {
		mt.Fatalf("decode update: %v", err)
	}
	if len(update.Updates) != 1 {
		mt.Fatalf("updates = %d, want 1", len(update.Updates))
	}
	return update.Updates[0].Q, update.Updates[0].U, update.Updates[0].Multi
}

func TestMongoFloorPlanAssetsHubReadsAssetFieldsOnly(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("floor plans", func(mt *mtest.T) {
		siteID := primitive.NewObjectID()
		floorPlanID := primitive.NewObjectID()
		mt.AddMockResponses(mtest.CreateCursorResponse(0, mt.DB.Name()+"."+mt.Coll.Name(), mtest.FirstBatch,
			bson.D{
				{Key: "_id", Value: siteID},
				{Key: "floor_plans", Value: bson.A{
					bson.D{{Key: "_id", Value: floorPlanID}, {Key: "imageAsset", Value: bson.D{
						{Key: "file", Value: "floor-plans/a.png"}, {Key: "provider", Value: "provider-a"},
					}}},
					bson.D{{Key: "_id", Value: primitive.NewObjectID()}},
				}},
			}))

		refs, withoutVaultImage, err := mongoFloorPlanAssetsHub{sites: mt.Coll}.FloorPlans(context.Background())
		if err != nil {
			mt.Fatalf("FloorPlans: %v", err)
		}
		if withoutVaultImage != 1 || len(refs) != 1 {
			mt.Fatalf("refs = %+v, without = %d", refs, withoutVaultImage)
		}
		if refs[0].SiteID != siteID || refs[0].FloorPlanID != floorPlanID || refs[0].File != "floor-plans/a.png" || refs[0].Account != "" {
			mt.Fatalf("ref = %+v", refs[0])
		}

		commands := floorPlanAssetsCommands(mt)
		var find struct {
			Projection bson.M `bson:"projection"`
		}
		if err := bson.Unmarshal(commands[0].Command, &find); err != nil {
			mt.Fatalf("decode find: %v", err)
		}
		for field := range find.Projection {
			if field == "floor_plans" || field == "floor_plans.image" {
				mt.Fatalf("projection loads %q, which can hold a data URL", field)
			}
		}
	})
}

func TestMongoFloorPlanAssetsMarkIsConditional(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("mark", func(mt *mtest.T) {
		siteID := primitive.NewObjectID()
		mt.AddMockResponses(
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 1}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 0}, bson.E{Key: "nModified", Value: 0}),
		)
		hub := mongoFloorPlanAssetsHub{sites: mt.Coll}
		ref := floorPlanAssetRef{SiteID: siteID, File: "floor-plans/a.png", Provider: "provider-a"}

		marked, err := hub.MarkAssets(context.Background(), ref)
		if err != nil || !marked {
			mt.Fatalf("first MarkAssets = %v, %v", marked, err)
		}
		marked, err = hub.MarkAssets(context.Background(), ref)
		if err != nil || marked {
			mt.Fatalf("MarkAssets without a match = %v, %v", marked, err)
		}

		q, u, multi := decodeFloorPlanAssetsUpdate(mt, floorPlanAssetsCommands(mt)[0].Command)
		if multi {
			mt.Fatal("mark updates many documents")
		}
		if q["_id"] != siteID {
			mt.Fatalf("filter _id = %v", q["_id"])
		}
		elem := q["floor_plans"].(bson.M)["$elemMatch"].(bson.M)
		if elem["imageAsset.file"] != "floor-plans/a.png" || elem["imageAsset.provider"] != "provider-a" {
			mt.Fatalf("elemMatch = %v", elem)
		}
		if in := elem["imageAsset.account"].(bson.M)["$in"].(bson.A); !reflect.DeepEqual(in, bson.A{nil, ""}) {
			mt.Fatalf("account condition = %v", in)
		}
		set := u["$set"].(bson.M)
		if len(set) != 1 || set["floor_plans.$.imageAsset.account"] != "assets" {
			mt.Fatalf("update = %v", u)
		}
	})
}

func TestMongoFloorPlanAssetsVault(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("vault", func(mt *mtest.T) {
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, mt.DB.Name()+".accounts", mtest.FirstBatch, bson.D{
				{Key: "account", Value: "hub-assets"}, {Key: "provider", Value: "provider-a"},
				{Key: "secondary_providers", Value: bson.A{"provider-b"}}, {Key: "limit", Value: "30"},
				{Key: "unlimited_retention", Value: true}, {Key: "directory", Value: "*"},
			}),
			mtest.CreateSuccessResponse(bson.E{Key: "values", Value: bson.A{"recordings"}}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: 1}, bson.E{Key: "nModified", Value: 1}),
		)
		vault := mongoFloorPlanAssetsVault{media: mt.DB.Collection("media"), accounts: mt.DB.Collection("accounts")}

		accounts, err := vault.Accounts(context.Background(), "hub-assets")
		if err != nil || len(accounts) != 1 || !accounts[0].UnlimitedRetention || accounts[0].SecondaryProviders[0] != "provider-b" {
			mt.Fatalf("Accounts = %+v, %v", accounts, err)
		}
		owners, err := vault.MediaOwners(context.Background(), "floor-plans/a.png", "provider-a")
		if err != nil || !reflect.DeepEqual(owners, []string{"recordings"}) {
			mt.Fatalf("MediaOwners = %v, %v", owners, err)
		}
		moved, err := vault.MoveMedia(context.Background(), "floor-plans/a.png", "provider-a", "hub-assets")
		if err != nil || moved != 1 {
			mt.Fatalf("MoveMedia = %d, %v", moved, err)
		}

		commands := floorPlanAssetsCommands(mt)
		var find struct {
			Projection bson.M `bson:"projection"`
		}
		if err := bson.Unmarshal(commands[0].Command, &find); err != nil {
			mt.Fatalf("decode accounts find: %v", err)
		}
		for _, secret := range []string{"access_key", "secret_access_key"} {
			if _, ok := find.Projection[secret]; ok {
				mt.Fatalf("accounts projection reads %s", secret)
			}
		}
		q, u, multi := decodeFloorPlanAssetsUpdate(mt, commands[2].Command)
		if !multi {
			mt.Fatal("media move must update every record of the file")
		}
		want := bson.M{"filename": "floor-plans/a.png", "provider": "provider-a", "account": bson.M{"$ne": "hub-assets"}}
		if !reflect.DeepEqual(q, want) {
			mt.Fatalf("media filter = %v, want %v", q, want)
		}
		if set := u["$set"].(bson.M); len(set) != 1 || set["account"] != "hub-assets" {
			mt.Fatalf("media update = %v", u)
		}
	})
}
