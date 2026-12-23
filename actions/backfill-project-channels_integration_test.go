package actions

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/uug-ai/models/pkg/models"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// TestProjectChannelsBackfillAgainstMongo runs every stage on a real server.
// Set CLI_TEST_MONGODB_URI to a disposable MongoDB; it creates and drops its
// own database.
func TestProjectChannelsBackfillAgainstMongo(t *testing.T) {
	uri := os.Getenv("CLI_TEST_MONGODB_URI")
	if uri == "" {
		t.Skip("CLI_TEST_MONGODB_URI is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect(context.Background())
	db := client.Database("project_channels_test_" + primitive.NewObjectID().Hex())
	defer db.Drop(context.Background())

	must := func(_ any, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(db.Collection("channels").Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "organisationId", Value: 1}, {Key: "source", Value: 1}, {Key: "legacyKey", Value: 1}},
		Options: options.Index().SetUnique(true).SetPartialFilterExpression(
			bson.M{"source": bson.M{"$exists": true, "$type": "string"}}),
	}))

	organisationID, otherOrganisationID, member, project := primitive.NewObjectID(), primitive.NewObjectID(), primitive.NewObjectID(), primitive.NewObjectID()
	for _, id := range []primitive.ObjectID{organisationID, otherOrganisationID} {
		must(db.Collection("organisation").InsertOne(ctx, bson.M{"_id": id}))
		must(db.Collection("users").InsertOne(ctx, bson.M{"_id": id, "channels": projectChannelsTestLegacy()}))
	}
	// An owner from before organisations-bootstrap has no organisation document.
	legacyOwner := primitive.NewObjectID()
	must(db.Collection("users").InsertOne(ctx, bson.M{"_id": legacyOwner, "role": "owner", "organisationId": legacyOwner.Hex(), "channels": projectChannelsTestLegacy()}))
	// An owner role inside someone else's organisation is not an organisation.
	must(db.Collection("users").InsertOne(ctx, bson.M{"_id": primitive.NewObjectID(), "role": "owner", "organisationId": organisationID.Hex(), "channels": projectChannelsTestLegacy()}))
	// A member's own channels are not used by anything.
	must(db.Collection("users").InsertOne(ctx, bson.M{"_id": member, "channels": projectChannelsTestLegacy()}))
	must(db.Collection("channels").InsertOne(ctx, models.Channel{
		Name: "Made in the editor", Type: models.ChannelTypeEmail, OrganisationId: organisationID.Hex(), ProjectId: organisationID, Enabled: true, Valid: true,
		Config: models.ChannelConfig{Email: &models.ChannelEmailConfig{Address: "new@example.com"}},
	}))

	ids := map[string]primitive.ObjectID{}
	insert := func(name string, document bson.M) {
		ids[name] = primitive.NewObjectID()
		document["_id"], document["title"] = ids[name], name
		must(db.Collection("alerts").InsertOne(ctx, document))
	}
	org := organisationID.Hex()
	insert("listed", bson.M{"organisationId": org, "channelsList": bson.A{"email", "slack"}})
	insert("own", bson.M{"organisationId": org, "channelsList": bson.A{"email", "telegram"}, "email_email": "door@example.com", "telegram_channel": "door"})
	insert("off", bson.M{"organisationId": org, "channelsList": bson.A{"webhook"}})
	insert("project", bson.M{"organisationId": org, "projectId": project, "channelsList": bson.A{"email"}})
	insert("project again", bson.M{"organisationId": org, "projectId": project, "channelsList": bson.A{"email"}})
	insert("object id", bson.M{"organisationId": organisationID, "channelsList": bson.A{"slack"}})
	insert("oldest", bson.M{"user_id": org, "channelsList": bson.A{"email"}})
	insert("null list", bson.M{"master_user_id": org, "channelsList": nil})
	insert("all", bson.M{"organisationId": org, "channelsAll": true, "channelsList": bson.A{}})
	insert("all own", bson.M{"organisationId": org, "channelsAll": true, "slack_hook": "https://hook/own"})
	insert("picked", bson.M{"organisationId": org, "channelsList": bson.A{"email"}, "channelIds": bson.A{}})
	insert("orphan", bson.M{"channelsList": bson.A{"email"}})
	insert("other", bson.M{"organisationId": otherOrganisationID.Hex(), "channelsList": bson.A{"email"}})

	insert("legacy owner", bson.M{"master_user_id": legacyOwner.Hex(), "channelsList": bson.A{"email"}})

	run := func(stage, mode, policy, organisation string) projectChannelsReport {
		t.Helper()
		report, err := runProjectChannelsBackfill(ctx, db, ProjectChannelsBackfillConfig{Stage: stage, Mode: mode, DisabledProviders: policy, OrganisationID: organisation})
		if err != nil {
			t.Fatal(err)
		}
		return report
	}
	count := func(collection string, filter bson.M) int64 {
		t.Helper()
		n, err := db.Collection(collection).CountDocuments(ctx, filter)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	alert := func(name string) (stored models.CustomAlert) {
		t.Helper()
		if err := db.Collection("alerts").FindOne(ctx, bson.M{"_id": ids[name]}, options.FindOne().SetProjection(bson.M{"organisationId": 0})).Decode(&stored); err != nil {
			t.Fatal(err)
		}
		return stored
	}

	run("channels", "dry-run", "skip", "")
	dry := run("alerts", "dry-run", "skip", "")
	if count("channels", bson.M{}) != 1 || count("alerts", bson.M{"channelIds": bson.M{"$exists": true}}) != 1 {
		t.Fatal("a dry run wrote")
	}

	if written := run("channels", "live", "skip", org).Written; written.Channels != 5 {
		t.Fatalf("channels = %+v, want one per configured provider", written)
	}
	if count("channels", bson.M{"organisationId": otherOrganisationID.Hex()}) != 0 {
		t.Fatal("wrote outside -organisation-id")
	}
	if written := run("channels", "live", "skip", "").Written; written.Channels != 10 || written.Errors != 0 {
		t.Fatalf("second run = %+v, want only the other two organisations", written)
	}

	first := run("alerts", "live", "skip", "")
	if first.Written.Alerts != dry.Convertible || first.Written.Errors != 0 || first.Written.ChangedMeantime != 0 {
		t.Fatalf("written = %+v, dry run said %d", first.Written, dry.Convertible)
	}
	// "off", "all" and "all own" use the switched-off webhook.
	if first.LeftOnLegacy["provider switched off"] != 3 || first.LeftOnLegacy["no organisation"] != 1 {
		t.Fatalf("left on legacy = %+v", first.LeftOnLegacy)
	}
	if alert("off").ChannelIds != nil {
		t.Fatal("a skipped alert was converted")
	}
	if count("channels", bson.M{"projectId": project}) != 1 {
		t.Fatal("alerts of one project must share its copy")
	}
	if got := alert("picked").ChannelIds; got == nil || len(*got) != 0 {
		t.Fatalf("picked selection changed: %v", got)
	}
	if alert("legacy owner").ChannelIds == nil {
		t.Fatal("an owner without an organisation document was skipped")
	}
	if again := run("alerts", "live", "skip", "").Written; again.Alerts != 0 || again.Channels != 0 {
		t.Fatalf("a second run wrote %+v", again)
	}

	if kept := run("alerts", "live", "keep", "").Written; kept.Alerts != 3 || kept.Errors != 0 {
		t.Fatalf("keep = %+v", kept)
	}
	if all := alert("all"); all.ChannelsAll || len(all.ChannelsList) != len(models.ChannelTypes()) || len(*all.ChannelIds) != 5 {
		t.Fatalf("all = %v %v %v", all.ChannelsAll, all.ChannelsList, all.ChannelIds)
	}

	// "picked" uses only migrated channels as far as the data shows, and sends
	// nothing where the legacy path would mail: the one difference to report.
	verify := run("verify", "live", "skip", "").Verify
	if verify.Different != 1 || verify.NotConverted != 1 || verify.Same != len(ids)-2 {
		t.Fatalf("verify = %+v", verify)
	}

	// An owner changing the provider makes the converted alerts differ.
	must(db.Collection("users").UpdateOne(ctx, bson.M{"_id": otherOrganisationID}, bson.M{"$set": bson.M{"channels.email.address": "moved@example.com"}}))
	if verify := run("verify", "live", "skip", otherOrganisationID.Hex()).Verify; verify.Different != 1 {
		t.Fatalf("verify after a change = %+v", verify)
	}
}
