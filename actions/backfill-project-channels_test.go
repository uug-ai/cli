package actions

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/uug-ai/models/pkg/models"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func projectChannelsTestState(legacy models.Channels) (*projectChannelsState, primitive.ObjectID) {
	organisationID := primitive.NewObjectID()
	return &projectChannelsState{
		organisations: map[primitive.ObjectID]struct{}{organisationID: {}},
		legacy:        map[primitive.ObjectID]models.Channels{organisationID: legacy},
		channels:      map[primitive.ObjectID]models.Channel{},
		migrated:      map[string]models.Channel{},
	}, organisationID
}

func projectChannelsTestAlert(organisationID primitive.ObjectID, alert models.CustomAlert) projectChannelsAlert {
	alert.Id = primitive.NewObjectID()
	return projectChannelsAlert{alert: alert, organisationID: organisationID, raw: bson.M{"_id": alert.Id}}
}

func projectChannelsTestLegacy() models.Channels {
	return models.Channels{
		Email:    models.Email{Enabled: true, Valid: true, Address: "owner@example.com"},
		Slack:    models.Slack{Enabled: true, Valid: true, Apikey: "bot", Channel: "C1", Hook: "https://hook/org"},
		Telegram: models.Telegram{Enabled: true, Valid: true, Token: "token", Channel: "chat"},
		Webhook:  models.Webhook{Enabled: false, Valid: true, Url: "https://off"},
		Pushover: models.Pushover{Enabled: true, Valid: false, Apikey: "untested"},
	}
}

func TestPlanAlertChannelsKeepsDestinations(t *testing.T) {
	otherProject := primitive.NewObjectID()
	for name, test := range map[string]struct {
		alert    models.CustomAlert
		policy   string
		reason   string
		channels int
		reaches  int
	}{
		"listed provider":              {alert: models.CustomAlert{ChannelsList: []string{"email"}}, channels: 1, reaches: 1},
		"repeated and unknown names":   {alert: models.CustomAlert{ChannelsList: []string{"email", "email", "fax"}}, channels: 1, reaches: 1},
		"own address":                  {alert: models.CustomAlert{ChannelsList: []string{"email"}, EmailEmail: "door@example.com"}, channels: 1, reaches: 1},
		"unselected own address":       {alert: models.CustomAlert{ChannelsList: []string{"slack"}, EmailEmail: "door@example.com"}, channels: 1, reaches: 1},
		"own slack hook over a bot":    {alert: models.CustomAlert{ChannelsList: []string{"slack"}, SlackHook: "https://hook/own", SlackBotname: "door"}, channels: 1, reaches: 1},
		"organisation hook over a bot": {alert: models.CustomAlert{ChannelsList: []string{"slack"}, SlackHook: "https://hook/org"}, channels: 1, reaches: 1},
		"own telegram chat":            {alert: models.CustomAlert{ChannelsList: []string{"telegram"}, TelegramChannel: "own"}, channels: 1, reaches: 1},
		"untested provider":            {alert: models.CustomAlert{ChannelsList: []string{"pushover"}}, channels: 1},
		"nothing selected":             {alert: models.CustomAlert{}},
		"other project":                {alert: models.CustomAlert{ChannelsList: []string{"email"}, ProjectId: &otherProject}, channels: 1, reaches: 1},
		"switched off, skip":           {alert: models.CustomAlert{ChannelsList: []string{"webhook"}}, reason: "provider switched off"},
		"switched off, stop":           {alert: models.CustomAlert{ChannelsList: []string{"webhook", "email"}}, policy: projectChannelsDisabledStop, channels: 2, reaches: 1},
		"switched off, keep":           {alert: models.CustomAlert{ChannelsList: []string{"webhook", "email"}}, policy: projectChannelsDisabledKeep, channels: 2, reaches: 2},
		"all, one switched off":        {alert: models.CustomAlert{ChannelsAll: true}, reason: "provider switched off"},
		"all, keep":                    {alert: models.CustomAlert{ChannelsAll: true}, policy: projectChannelsDisabledKeep, channels: 5, reaches: 4},
	} {
		t.Run(name, func(t *testing.T) {
			state, organisationID := projectChannelsTestState(projectChannelsTestLegacy())
			if test.policy == "" {
				test.policy = projectChannelsDisabledSkip
			}
			plan := planAlertChannels(state, projectChannelsTestAlert(organisationID, test.alert), test.policy)
			if plan.reason != test.reason {
				t.Fatalf("reason = %q (%+v), want %q", plan.reason, plan.detail, test.reason)
			}
			if test.reason != "" {
				return
			}
			if len(plan.channels) != test.channels || len(plan.reaches) != test.reaches {
				t.Fatalf("got %d channels reaching %d, want %d reaching %d", len(plan.channels), len(plan.reaches), test.channels, test.reaches)
			}
			for _, channel := range plan.channels {
				if err := channel.Validate(); err != nil {
					t.Fatalf("invalid channel: %v", err)
				}
				if test.alert.ProjectId != nil && channel.ProjectId != otherProject {
					t.Fatalf("channel is in project %s", channel.ProjectId.Hex())
				}
			}
		})
	}
}

func TestPlanAlertChannelsLeavesAlertWhenStoredChannelIsStale(t *testing.T) {
	state, organisationID := projectChannelsTestState(projectChannelsTestLegacy())
	stale, _ := models.LegacyChannel(organisationID, models.Channels{Email: models.Email{Enabled: true, Valid: true, Address: "old@example.com"}}, models.ChannelTypeEmail)
	stale.Id = primitive.NewObjectID()
	state.remember(stale)
	plan := planAlertChannels(state, projectChannelsTestAlert(organisationID, models.CustomAlert{ChannelsList: []string{"email"}}), projectChannelsDisabledSkip)
	if plan.reason != "destinations would change" || !reflect.DeepEqual(plan.detail.Missing, []string{"email"}) || !reflect.DeepEqual(plan.detail.Extra, []string{"email"}) {
		t.Fatalf("plan = %+v", plan.detail)
	}
}

func TestProjectChannelsAlertOrganisation(t *testing.T) {
	id, other := primitive.NewObjectID(), primitive.NewObjectID()
	for name, test := range map[string]struct {
		raw  bson.M
		want primitive.ObjectID
	}{
		"canonical string":    {bson.M{"organisationId": id.Hex(), "master_user_id": other.Hex()}, id},
		"canonical object id": {bson.M{"organisationId": id}, id},
		"master":              {bson.M{"organisationId": "", "master_user_id": id.Hex(), "user_id": other.Hex()}, id},
		"user":                {bson.M{"user_id": id.Hex()}, id},
		"invalid canonical":   {bson.M{"organisationId": "x", "user_id": id.Hex()}, primitive.NilObjectID},
		"none":                {bson.M{}, primitive.NilObjectID},
	} {
		if got := projectChannelsAlertOrganisation(test.raw); got != test.want {
			t.Errorf("%s: got %s, want %s", name, got.Hex(), test.want.Hex())
		}
	}
}

func TestConvertAlertUpdateListsAllChannelsAlert(t *testing.T) {
	ids := []primitive.ObjectID{primitive.NewObjectID()}
	set := convertAlertUpdate(models.CustomAlert{ChannelsAll: true}, ids)["$set"].(bson.M)
	if set["channelsAll"] != false || len(set["channelsList"].([]models.ChannelType)) != len(models.ChannelTypes()) {
		t.Fatalf("set = %+v", set)
	}
	if set := convertAlertUpdate(models.CustomAlert{ChannelsList: []string{"email"}}, ids)["$set"].(bson.M); len(set) != 1 {
		t.Fatalf("listed alert set = %+v", set)
	}
}

func TestVerifyAlertChannels(t *testing.T) {
	state, organisationID := projectChannelsTestState(projectChannelsTestLegacy())
	email, _ := models.LegacyChannel(organisationID, projectChannelsTestLegacy(), models.ChannelTypeEmail)
	email.Id = primitive.NewObjectID()
	own := email
	own.Id, own.Source, own.LegacyKey = primitive.NewObjectID(), "", ""
	own.Config = models.ChannelConfig{Email: &models.ChannelEmailConfig{Address: "picked@example.com"}}
	state.remember(email)
	state.remember(own)
	add := func(ids []primitive.ObjectID, list ...string) {
		state.alerts = append(state.alerts, projectChannelsTestAlert(organisationID, models.CustomAlert{ChannelsList: list, ChannelIds: &ids}))
	}
	add([]primitive.ObjectID{email.Id}, "email")
	add([]primitive.ObjectID{email.Id}, "slack")
	add([]primitive.ObjectID{own.Id}, "email")
	state.alerts = append(state.alerts, projectChannelsTestAlert(organisationID, models.CustomAlert{}))

	var report projectChannelsReport
	verifyAlertChannels(state, &report)
	if want := (projectChannelsVerifyOutcome{Same: 1, Different: 1, PickedByMember: 1, NotConverted: 1}); *report.Verify != want {
		t.Fatalf("verify = %+v, want %+v", *report.Verify, want)
	}
	encoded, _ := json.Marshal(report)
	if strings.Contains(string(encoded), "example.com") || strings.Contains(string(encoded), "hook") {
		t.Fatalf("report holds a destination: %s", encoded)
	}
}

func TestBackfillAlertChannelsWrites(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	run := func(mt *mtest.T, live bool, matched int32) projectChannelsReport {
		state, organisationID := projectChannelsTestState(projectChannelsTestLegacy())
		item := projectChannelsTestAlert(organisationID, models.CustomAlert{ChannelsList: []string{"email"}})
		item.raw["channelsList"] = bson.A{"email"}
		state.alerts = []projectChannelsAlert{item}
		report := projectChannelsReport{}
		if live {
			report.Written = &projectChannelsBackfillWrites{}
			stored, _ := models.LegacyChannel(organisationID, projectChannelsTestLegacy(), models.ChannelTypeEmail)
			stored.Id = primitive.NewObjectID()
			mt.AddMockResponses(
				mtest.CreateSuccessResponse(bson.E{Key: "value", Value: stored}),
				mtest.CreateSuccessResponse(bson.E{Key: "n", Value: matched}, bson.E{Key: "nModified", Value: matched}),
			)
		}
		if err := backfillAlertChannels(context.Background(), mt.DB, state, projectChannelsDisabledSkip, &report); err != nil {
			mt.Fatal(err)
		}
		return report
	}
	mt.Run("dry run writes nothing", func(mt *mtest.T) {
		if report := run(mt, false, 0); report.Convertible != 1 || len(mt.GetAllStartedEvents()) != 0 {
			mt.Fatalf("report = %+v, commands = %d", report, len(mt.GetAllStartedEvents()))
		}
	})
	mt.Run("live inserts the channel and converts the alert", func(mt *mtest.T) {
		report := run(mt, true, 1)
		if report.Written.Channels != 1 || report.Written.Alerts != 1 {
			mt.Fatalf("written = %+v", report.Written)
		}
		events := mt.GetAllStartedEvents()
		if _, err := events[0].Command.LookupErr("update", "$set"); err == nil {
			mt.Fatal("an organisation channel must only be inserted")
		}
		query := events[1].Command.Lookup("updates", "0", "q").Document()
		if _, err := query.LookupErr("channelsList", "$eq"); err != nil {
			mt.Fatalf("filter does not guard channelsList: %s", query)
		}
		if exists, ok := query.Lookup("email_email", "$exists").BooleanOK(); !ok || exists {
			mt.Fatalf("filter does not guard an absent override: %s", query)
		}
		if query.Lookup("channelIds").Type != bson.TypeNull {
			mt.Fatalf("filter does not require a missing channelIds: %s", query)
		}
	})
	mt.Run("alert changed meanwhile", func(mt *mtest.T) {
		if report := run(mt, true, 0); report.Written.Alerts != 0 || report.Written.ChangedMeantime != 1 {
			mt.Fatalf("written = %+v", report.Written)
		}
	})
}
