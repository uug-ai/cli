package actions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/uug-ai/cli/database"
	"github.com/uug-ai/models/pkg/models"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readpref"
)

// backfill-project-channels moves the legacy notification channels
// (users.channels plus the overrides stored on custom alerts) to the
// project-scoped channels collection. It runs in three stages:
//
//   - channels: insert the organisation's legacy providers as channels. Insert
//     only, so it never overwrites what the Hub API write-through stored.
//   - alerts: give every custom alert without channelIds the channels it
//     delivers through today.
//   - verify: compare what every converted alert sends to with what the legacy
//     path would send to. Never writes.
//
// The alerts stage only converts an alert when the new destinations equal the
// legacy ones. Any other alert is left on the legacy path, where it keeps
// delivering, and is reported.

const (
	projectChannelsExitOperational = 1
	projectChannelsExitDifferences = 2
	projectChannelsExitUsage       = 64

	projectChannelsStageChannels = "channels"
	projectChannelsStageAlerts   = "alerts"
	projectChannelsStageVerify   = "verify"

	// A custom alert delivers through a provider the owner switched off, while
	// a channel that is off never delivers. The policy decides what happens.
	projectChannelsDisabledSkip = "skip" // leave the alert on the legacy path
	projectChannelsDisabledStop = "stop" // convert; the alert stops sending there
	projectChannelsDisabledKeep = "keep" // convert with an enabled channel of its own

	projectChannelsActor = "backfill-project-channels"
)

type ProjectChannelsBackfillConfig struct {
	Mode                       string
	Stage                      string
	DisabledProviders          string
	OrganisationID             string
	MongoDBURI                 string
	MongoDBHost                string
	MongoDBPort                string
	MongoDBSourceDatabase      string
	MongoDBDestinationDatabase string
	MongoDBDatabaseCredentials string
	MongoDBUsername            string
	MongoDBPassword            string
	MigrationTimeoutMinutes    int
	ReportFile                 string
}

// projectChannelsReport holds counts, ids and channel types only: never a
// destination, credential, title or name.
type projectChannelsReport struct {
	Mode              string `json:"mode"`
	Stage             string `json:"stage"`
	DisabledProviders string `json:"disabledProviders,omitempty"`
	Database          string `json:"database"`
	StartedAt         string `json:"startedAt"`
	CompletedAt       string `json:"completedAt"`

	// Stage channels.
	Organisations    int            `json:"organisations,omitempty"`
	ChannelsExisting int            `json:"channelsExisting,omitempty"`
	ChannelsToInsert map[string]int `json:"channelsToInsert,omitempty"`

	// Stages alerts and verify.
	Alerts           int `json:"alerts,omitempty"`
	AlreadyConverted int `json:"alreadyConverted,omitempty"`
	Convertible      int `json:"convertible,omitempty"`
	// SendsNothing counts convertible alerts that reach nobody, before and after.
	SendsNothing int `json:"sendsNothing,omitempty"`
	// AllChannels counts convertible channelsAll alerts, written as a list.
	AllChannels int `json:"allChannels,omitempty"`
	// OwnChannels counts the per-alert channels to write.
	OwnChannels int `json:"ownChannels,omitempty"`
	// ProjectCopies counts copies of a provider into a non-default project.
	ProjectCopies int `json:"projectCopies,omitempty"`
	// StartsSending lists, per type, convertible alerts that deliver through a
	// type the legacy pipeline skips unless NOTIFY_ALL_CHANNEL_TYPES is on.
	// Project channels always send every type.
	StartsSending map[string]int `json:"startsSendingWithoutNotifyAll,omitempty"`
	// StopsSending lists, per type, what policy "stop" switches off.
	StopsSending map[string]int                 `json:"stopsSending,omitempty"`
	LeftOnLegacy map[string]int                 `json:"leftOnLegacy,omitempty"`
	Details      []projectChannelsAlertDetail   `json:"details,omitempty"`
	Verify       *projectChannelsVerifyOutcome  `json:"verify,omitempty"`
	Written      *projectChannelsBackfillWrites `json:"written,omitempty"`
}

type projectChannelsAlertDetail struct {
	AlertID        string   `json:"alertId"`
	OrganisationID string   `json:"organisationId,omitempty"`
	Reason         string   `json:"reason"`
	Types          []string `json:"types,omitempty"`
	Missing        []string `json:"missing,omitempty"`
	Extra          []string `json:"extra,omitempty"`
}

type projectChannelsVerifyOutcome struct {
	Same int `json:"same"`
	// Different counts alerts that only use migrated channels but do not send
	// where the legacy path would.
	Different int `json:"different"`
	// PickedByMember counts alerts whose selection was made in the alert
	// editor, which is expected to differ from the legacy settings.
	PickedByMember int `json:"pickedByMember"`
	NotConverted   int `json:"notConverted"`
}

type projectChannelsBackfillWrites struct {
	Channels        int `json:"channels"`
	Alerts          int `json:"alerts"`
	ChangedMeantime int `json:"changedMeantime"`
	Errors          int `json:"errors"`
}

type projectChannelsBackfillError struct {
	code int
	err  error
}

func (e *projectChannelsBackfillError) Error() string { return e.err.Error() }
func (e *projectChannelsBackfillError) Unwrap() error { return e.err }

func ProjectChannelsBackfillExitCode(err error) int {
	if err == nil {
		return 0
	}
	var backfillError *projectChannelsBackfillError
	if errors.As(err, &backfillError) {
		return backfillError.code
	}
	return projectChannelsExitOperational
}

func normalizeProjectChannelsConfig(config ProjectChannelsBackfillConfig) ProjectChannelsBackfillConfig {
	config.Mode = strings.ToLower(strings.TrimSpace(config.Mode))
	if config.Mode == "" {
		config.Mode = "dry-run"
	}
	config.Stage = strings.ToLower(strings.TrimSpace(config.Stage))
	config.DisabledProviders = strings.ToLower(strings.TrimSpace(config.DisabledProviders))
	if config.DisabledProviders == "" {
		config.DisabledProviders = projectChannelsDisabledSkip
	}
	config.OrganisationID = strings.TrimSpace(config.OrganisationID)
	config.MongoDBURI = strings.TrimSpace(config.MongoDBURI)
	config.MongoDBDestinationDatabase = strings.TrimSpace(config.MongoDBDestinationDatabase)
	if config.MongoDBDestinationDatabase == "" {
		config.MongoDBDestinationDatabase = strings.TrimSpace(config.MongoDBSourceDatabase)
	}
	config.ReportFile = strings.TrimSpace(config.ReportFile)
	return config
}

func validateProjectChannelsConfig(config ProjectChannelsBackfillConfig) error {
	if config.Mode != "dry-run" && config.Mode != "live" {
		return fmt.Errorf("mode must be dry-run or live, got %q", config.Mode)
	}
	switch config.Stage {
	case projectChannelsStageChannels, projectChannelsStageAlerts, projectChannelsStageVerify:
	default:
		return fmt.Errorf("stage must be channels, alerts or verify, got %q", config.Stage)
	}
	switch config.DisabledProviders {
	case projectChannelsDisabledSkip, projectChannelsDisabledStop, projectChannelsDisabledKeep:
	default:
		return fmt.Errorf("disabled-providers must be skip, stop or keep, got %q", config.DisabledProviders)
	}
	if config.OrganisationID != "" {
		if id, err := primitive.ObjectIDFromHex(config.OrganisationID); err != nil || id.IsZero() {
			return errors.New("organisation-id must be an ObjectID")
		}
	}
	if config.MongoDBDestinationDatabase == "" || strings.HasPrefix(config.MongoDBDestinationDatabase, "-") {
		return errors.New("an explicit MongoDB source or destination database is required")
	}
	if config.MongoDBURI == "" && strings.TrimSpace(config.MongoDBHost) == "" {
		return errors.New("provide -mongodb-uri or -mongodb-host")
	}
	return nil
}

// BackfillProjectChannels runs the backfill-project-channels action.
func BackfillProjectChannels(config ProjectChannelsBackfillConfig) error {
	config = normalizeProjectChannelsConfig(config)
	if err := validateProjectChannelsConfig(config); err != nil {
		return &projectChannelsBackfillError{code: projectChannelsExitUsage, err: err}
	}

	ctx, cancel := context.WithCancel(context.Background())
	if config.MigrationTimeoutMinutes > 0 {
		ctx, cancel = context.WithTimeout(context.Background(), time.Duration(config.MigrationTimeoutMinutes)*time.Minute)
	}
	defer cancel()

	var db *database.DB
	if config.MongoDBURI != "" {
		db = database.NewMongoDBURI(config.MongoDBURI)
	} else {
		db = database.NewMongoDBHost(config.MongoDBHost, config.MongoDBPort, config.MongoDBDatabaseCredentials, config.MongoDBUsername, config.MongoDBPassword)
	}
	defer db.Client.Disconnect(context.Background())
	if err := db.Client.Ping(ctx, readpref.Primary()); err != nil {
		return &projectChannelsBackfillError{code: projectChannelsExitOperational, err: fmt.Errorf("MongoDB preflight failed: %w", err)}
	}

	report, runErr := runProjectChannelsBackfill(ctx, db.Client.Database(config.MongoDBDestinationDatabase), config)
	report.CompletedAt = time.Now().UTC().Format(time.RFC3339)
	if err := writeProjectChannelsReport(report, config.ReportFile); err != nil {
		return &projectChannelsBackfillError{code: projectChannelsExitOperational, err: err}
	}
	if runErr != nil {
		return &projectChannelsBackfillError{code: projectChannelsExitOperational, err: runErr}
	}
	if report.Verify != nil && report.Verify.Different > 0 {
		return &projectChannelsBackfillError{code: projectChannelsExitDifferences, err: fmt.Errorf("%d converted alert(s) do not send where they used to", report.Verify.Different)}
	}
	return nil
}

func runProjectChannelsBackfill(ctx context.Context, db *mongo.Database, config ProjectChannelsBackfillConfig) (projectChannelsReport, error) {
	report := projectChannelsReport{
		Mode:      config.Mode,
		Stage:     config.Stage,
		Database:  db.Name(),
		StartedAt: time.Now().UTC().Format(time.RFC3339),
	}
	if config.Stage == projectChannelsStageAlerts {
		report.DisabledProviders = config.DisabledProviders
	}
	if config.Mode == "live" && config.Stage != projectChannelsStageVerify {
		report.Written = &projectChannelsBackfillWrites{}
	}
	state, err := loadProjectChannelsState(ctx, db, config.OrganisationID)
	if err != nil {
		return report, err
	}
	switch config.Stage {
	case projectChannelsStageChannels:
		err = backfillLegacyChannels(ctx, db, state, &report)
	case projectChannelsStageAlerts:
		err = backfillAlertChannels(ctx, db, state, config.DisabledProviders, &report)
	default:
		verifyAlertChannels(state, &report)
	}
	if err == nil && report.Written != nil && report.Written.Errors > 0 {
		err = fmt.Errorf("%d write(s) failed; re-run to retry", report.Written.Errors)
	}
	return report, err
}

// projectChannelsState is everything a run reads.
type projectChannelsState struct {
	// organisations holds organisation documents and owners without one.
	organisations map[primitive.ObjectID]struct{}
	// legacy is users.channels of the user document whose _id is the
	// organisation id, which is the one the Hub API and the pipeline use.
	legacy   map[primitive.ObjectID]models.Channels
	channels map[primitive.ObjectID]models.Channel
	// migrated indexes channels by organisation, source and legacy key.
	migrated map[string]models.Channel
	alerts   []projectChannelsAlert
}

type projectChannelsUser struct {
	ID             primitive.ObjectID `bson:"_id"`
	Channels       *models.Channels   `bson:"channels"`
	Role           any                `bson:"role"`
	OrganisationID any                `bson:"organisationId"`
}

// ownsImplicitOrganisation reports whether the account is an owner from before
// organisations-bootstrap. It has no organisation document, but the Hub API and
// the pipeline already use its _id as the organisation id. An account that
// belongs to another organisation is not one.
func (u projectChannelsUser) ownsImplicitOrganisation() bool {
	if u.Role != "owner" {
		return false
	}
	switch id := u.OrganisationID.(type) {
	case nil:
		return true
	case string:
		return id == "" || id == u.ID.Hex()
	case primitive.ObjectID:
		return id == u.ID
	}
	return false
}

type projectChannelsAlert struct {
	alert models.CustomAlert
	raw   bson.M
	// organisationID is zero when no organisation can be resolved.
	organisationID primitive.ObjectID
	decodeError    bool
}

func migratedChannelKey(organisationID string, source models.ChannelSource, legacyKey string) string {
	return organisationID + "|" + string(source) + "|" + legacyKey
}

func loadProjectChannelsState(ctx context.Context, db *mongo.Database, organisationID string) (*projectChannelsState, error) {
	state := &projectChannelsState{
		organisations: map[primitive.ObjectID]struct{}{},
		legacy:        map[primitive.ObjectID]models.Channels{},
		channels:      map[primitive.ObjectID]models.Channel{},
		migrated:      map[string]models.Channel{},
	}
	idFilter, channelFilter := bson.M{}, bson.M{}
	var scope primitive.ObjectID
	if organisationID != "" {
		scope, _ = primitive.ObjectIDFromHex(organisationID)
		idFilter["_id"] = scope
		channelFilter["organisationId"] = scope.Hex()
	}

	var organisations []struct {
		ID primitive.ObjectID `bson:"_id"`
	}
	if err := findAll(ctx, db.Collection("organisation"), idFilter, bson.M{"_id": 1}, &organisations); err != nil {
		return nil, err
	}
	for _, organisation := range organisations {
		state.organisations[organisation.ID] = struct{}{}
	}

	userFilter := bson.M{"$or": bson.A{
		bson.M{"channels": bson.M{"$type": "object"}},
		bson.M{"role": "owner"},
	}}
	if !scope.IsZero() {
		userFilter["_id"] = scope
	}
	var users []projectChannelsUser
	if err := findAll(ctx, db.Collection("users"), userFilter, bson.M{"channels": 1, "role": 1, "organisationId": 1}, &users); err != nil {
		return nil, err
	}
	for _, user := range users {
		if user.ownsImplicitOrganisation() {
			state.organisations[user.ID] = struct{}{}
		}
		if _, ok := state.organisations[user.ID]; ok && user.Channels != nil {
			state.legacy[user.ID] = *user.Channels
		}
	}

	var channels []models.Channel
	if err := findAll(ctx, db.Collection("channels"), channelFilter, nil, &channels); err != nil {
		return nil, err
	}
	for _, channel := range channels {
		state.remember(channel)
	}

	var documents []bson.Raw
	if err := findAll(ctx, db.Collection("alerts"), bson.M{}, projectChannelsAlertProjection(), &documents); err != nil {
		return nil, err
	}
	for _, document := range documents {
		alert := decodeProjectChannelsAlert(document)
		if !scope.IsZero() && alert.organisationID != scope {
			continue
		}
		state.alerts = append(state.alerts, alert)
	}
	return state, nil
}

func (s *projectChannelsState) remember(channel models.Channel) {
	if !channel.Id.IsZero() {
		s.channels[channel.Id] = channel
	}
	if channel.Source != "" {
		s.migrated[migratedChannelKey(channel.OrganisationId, channel.Source, channel.LegacyKey)] = channel
	}
}

// findAll hides driver messages for decode failures: they can quote values.
func findAll(ctx context.Context, collection *mongo.Collection, filter, projection bson.M, target any) error {
	findOptions := options.Find()
	if projection != nil {
		findOptions.SetProjection(projection)
	}
	cursor, err := collection.Find(ctx, filter, findOptions)
	if err != nil {
		return fmt.Errorf("query %s: %w", collection.Name(), err)
	}
	if err := cursor.All(ctx, target); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("read %s failed", collection.Name())
	}
	return nil
}

// projectChannelsSelectionFields are the alert fields the legacy path reads to
// choose destinations. The conversion only applies while they are unchanged.
func projectChannelsSelectionFields() []string {
	fields := []string{"channelsAll", "channelsList", "slack_botname"}
	for _, channelType := range models.ChannelTypes() {
		fields = append(fields, models.LegacyAlertOverrideFields(channelType)...)
	}
	return fields
}

func projectChannelsAlertProjection() bson.M {
	projection := bson.M{"title": 1, "organisationId": 1, "master_user_id": 1, "user_id": 1, "projectId": 1, "channelIds": 1}
	for _, field := range projectChannelsSelectionFields() {
		projection[field] = 1
	}
	return projection
}

func decodeProjectChannelsAlert(document bson.Raw) projectChannelsAlert {
	var result projectChannelsAlert
	if err := bson.Unmarshal(document, &result.raw); err != nil {
		result.decodeError = true
		return result
	}
	result.organisationID = projectChannelsAlertOrganisation(result.raw)
	// organisationId may be stored as an ObjectID, which the model cannot hold.
	decodable := bson.M{}
	for key, value := range result.raw {
		switch key {
		case "organisationId", "master_user_id", "user_id":
		default:
			decodable[key] = value
		}
	}
	encoded, err := bson.Marshal(decodable)
	if err == nil {
		err = bson.Unmarshal(encoded, &result.alert)
	}
	if id, ok := result.raw["_id"].(primitive.ObjectID); ok {
		result.alert.Id = id
	}
	result.decodeError = err != nil || result.alert.Id.IsZero()
	return result
}

// projectChannelsAlertOrganisation mirrors the pipeline's alert ownership:
// organisationId, else master_user_id, else user_id.
func projectChannelsAlertOrganisation(raw bson.M) primitive.ObjectID {
	for _, field := range []string{"organisationId", "master_user_id", "user_id"} {
		switch value := raw[field].(type) {
		case nil:
			continue
		case primitive.ObjectID:
			return value
		case string:
			if value == "" {
				continue
			}
			id, err := primitive.ObjectIDFromHex(value)
			if err != nil {
				return primitive.NilObjectID
			}
			return id
		default:
			return primitive.NilObjectID
		}
	}
	return primitive.NilObjectID
}

// projectChannelDestination is what one delivery depends on.
type projectChannelDestination struct {
	channelType models.ChannelType
	fields      [4]string
}

// destinationOf reduces a config to the fields its delivery uses, so a stored
// value the sender ignores never counts as a difference.
func destinationOf(channelType models.ChannelType, config models.ChannelConfig) projectChannelDestination {
	d := projectChannelDestination{channelType: channelType}
	switch {
	case config.Email != nil:
		d.fields = [4]string{config.Email.Address}
	case config.Slack != nil:
		slack := models.Slack{DeliveryMode: config.Slack.DeliveryMode, Hook: config.Slack.Hook, Apikey: config.Slack.ApiKey, Channel: config.Slack.Channel}
		mode, err := slack.ResolveDeliveryMode()
		switch {
		case err != nil:
			d.fields = [4]string{"invalid"}
		case mode == models.SlackDeliveryModeBot:
			d.fields = [4]string{mode, slack.Apikey, slack.Channel, config.Slack.Username}
		default:
			d.fields = [4]string{mode, slack.Hook, "", config.Slack.Username}
		}
	case config.Webhook != nil:
		d.fields = [4]string{config.Webhook.Url}
	case config.Pushbullet != nil:
		d.fields = [4]string{config.Pushbullet.ApiKey}
	case config.Telegram != nil:
		d.fields = [4]string{config.Telegram.Token, config.Telegram.Channel}
	case config.Alexa != nil:
		d.fields = [4]string{config.Alexa.AccessCode}
	case config.Ifttt != nil:
		d.fields = [4]string{config.Ifttt.Token}
	case config.Pushover != nil:
		d.fields = [4]string{config.Pushover.ApiKey, config.Pushover.SendTo}
	case config.Sms != nil:
		d.fields = [4]string{config.Sms.AccountSid, config.Sms.AuthToken, config.Sms.From, config.Sms.To}
	}
	return d
}

// legacyDestinations is where the legacy path sends an alert. It follows
// hub-pipeline-notification's ComputeChannels and GetChannels on its own,
// rather than through models.LegacyAlertChannel, so it checks that mapping
// instead of repeating it. off holds the types whose provider is switched off
// for the organisation, which a custom alert delivers through anyway.
func legacyDestinations(alert models.CustomAlert, legacy models.Channels) (destinations map[projectChannelDestination]struct{}, off map[models.ChannelType]bool) {
	destinations = map[projectChannelDestination]struct{}{}
	off = map[models.ChannelType]bool{}
	add := func(channelType models.ChannelType, enabled, valid bool, config models.ChannelConfig) {
		if !valid {
			return
		}
		destinations[destinationOf(channelType, config)] = struct{}{}
		off[channelType] = !enabled
	}
	override := func(target *string, value string) bool {
		if value == "" {
			return false
		}
		*target = value
		return true
	}
	for _, channelType := range alertChannelTypes(alert) {
		switch channelType {
		case models.ChannelTypeEmail:
			c := legacy.Email
			own := override(&c.Address, alert.EmailEmail)
			add(channelType, c.Enabled || own, c.Valid || own, models.ChannelConfig{Email: &models.ChannelEmailConfig{Address: c.Address}})
		case models.ChannelTypeSlack:
			c := legacy.Slack
			own := alert.SlackHook != ""
			if own {
				if alert.SlackHook != c.Hook {
					c.DeliveryMode, c.Apikey, c.Channel = models.SlackDeliveryModeWebhook, "", ""
				}
				c.Hook, c.Username = alert.SlackHook, alert.SlackBotname
			}
			add(channelType, c.Enabled || own, c.Valid || own, models.ChannelConfig{Slack: &models.ChannelSlackConfig{DeliveryMode: c.DeliveryMode, Hook: c.Hook, ApiKey: c.Apikey, Channel: c.Channel, Username: c.Username}})
		case models.ChannelTypeWebhook:
			c := legacy.Webhook
			own := override(&c.Url, alert.WebhookUrl)
			add(channelType, c.Enabled || own, c.Valid || own, models.ChannelConfig{Webhook: &models.ChannelWebhookConfig{Url: c.Url}})
		case models.ChannelTypePushbullet:
			c := legacy.Pushbullet
			own := override(&c.Apikey, alert.PushbulletApikey)
			add(channelType, c.Enabled || own, c.Valid || own, models.ChannelConfig{Pushbullet: &models.ChannelPushbulletConfig{ApiKey: c.Apikey}})
		case models.ChannelTypeTelegram:
			c := legacy.Telegram
			token := override(&c.Token, alert.TelegramToken)
			channel := override(&c.Channel, alert.TelegramChannel)
			add(channelType, c.Enabled || token || channel, c.Valid || token, models.ChannelConfig{Telegram: &models.ChannelTelegramConfig{Token: c.Token, Channel: c.Channel}})
		case models.ChannelTypeAlexa:
			c := legacy.Alexa
			own := override(&c.Accesscode, alert.AlexaToken)
			add(channelType, c.Enabled || own, c.Valid || own, models.ChannelConfig{Alexa: &models.ChannelAlexaConfig{AccessCode: c.Accesscode}})
		case models.ChannelTypeIfttt:
			c := legacy.Ifttt
			own := override(&c.Token, alert.IftttToken)
			add(channelType, c.Enabled || own, c.Valid || own, models.ChannelConfig{Ifttt: &models.ChannelIftttConfig{Token: c.Token}})
		case models.ChannelTypePushover:
			c := legacy.Pushover
			key := override(&c.Apikey, alert.PushoverApikey)
			sendTo := override(&c.Sendto, alert.PushoverSendto)
			add(channelType, c.Enabled || key || sendTo, c.Valid || key, models.ChannelConfig{Pushover: &models.ChannelPushoverConfig{ApiKey: c.Apikey, SendTo: c.Sendto}})
		case models.ChannelTypeSms:
			c := legacy.Sms
			sid := override(&c.Accountsid, alert.SMSAccountsid)
			other := override(&c.AuthToken, alert.SMSAuthtoken)
			other = override(&c.From, alert.SMSTelfrom) || other
			other = override(&c.To, alert.SMSTelto) || other
			add(channelType, c.Enabled || sid || other, c.Valid || sid, models.ChannelConfig{Sms: &models.ChannelSmsConfig{AccountSid: c.Accountsid, AuthToken: c.AuthToken, From: c.From, To: c.To}})
		}
	}
	return destinations, off
}

// alertChannelTypes lists the types an alert selects on the legacy path, each
// once, ignoring names the pipeline does not know.
func alertChannelTypes(alert models.CustomAlert) []models.ChannelType {
	if alert.ChannelsAll {
		return models.ChannelTypes()
	}
	seen := map[models.ChannelType]bool{}
	var types []models.ChannelType
	for _, name := range alert.ChannelsList {
		channelType := models.ChannelType(name)
		if channelType.IsValid() && !seen[channelType] {
			seen[channelType] = true
			types = append(types, channelType)
		}
	}
	return types
}

// projectChannelDestinations is where project channels send: only the ones
// that are on, valid and in the alert's organisation and project.
func projectChannelDestinations(channels []models.Channel, organisationID, projectID primitive.ObjectID) map[projectChannelDestination]struct{} {
	destinations := map[projectChannelDestination]struct{}{}
	for _, channel := range channels {
		if channel.Enabled && channel.Valid && channel.OrganisationId == organisationID.Hex() &&
			models.ResolveProjectId(organisationID, &channel.ProjectId) == projectID {
			destinations[destinationOf(channel.Type, channel.Config)] = struct{}{}
		}
	}
	return destinations
}

// destinationTypesMissing returns the types of the destinations in a that b
// does not have.
func destinationTypesMissing(a, b map[projectChannelDestination]struct{}) []string {
	types := []string{}
	for destination := range a {
		if _, ok := b[destination]; !ok {
			types = append(types, string(destination.channelType))
		}
	}
	sort.Strings(types)
	return types
}

// legacyProjectChannel is an organisation provider in one project. The default
// project uses the key the write-through uses; another project gets its own
// copy, because an alert only delivers through channels in its own project.
func legacyProjectChannel(organisationID, projectID primitive.ObjectID, legacy models.Channels, channelType models.ChannelType) (models.Channel, bool) {
	channel, configured := models.LegacyChannel(organisationID, legacy, channelType)
	if projectID != models.DefaultProjectId(organisationID) {
		channel.ProjectId = projectID
		channel.LegacyKey = projectID.Hex() + "/" + models.LegacyChannelKey(channelType)
	}
	return channel, configured
}

type projectChannelsPlan struct {
	// channels are the alert's channels. One without an Id is not stored yet.
	channels []models.Channel
	stops    []string
	reason   string
	detail   projectChannelsAlertDetail
	reaches  map[projectChannelDestination]struct{}
}

// planAlertChannels resolves the channels an alert should select. reason is
// set when the alert has to stay on the legacy path.
func planAlertChannels(state *projectChannelsState, item projectChannelsAlert, policy string) projectChannelsPlan {
	plan := projectChannelsPlan{detail: projectChannelsAlertDetail{AlertID: item.alert.Id.Hex()}}
	leave := func(reason string, types []string) projectChannelsPlan {
		plan.reason = reason
		plan.detail.Reason = reason
		plan.detail.Types = types
		return plan
	}
	if item.decodeError {
		return leave("unreadable", nil)
	}
	if _, ok := state.organisations[item.organisationID]; !ok {
		return leave("no organisation", nil)
	}
	plan.detail.OrganisationID = item.organisationID.Hex()

	organisationID, alert := item.organisationID, item.alert
	projectID := models.ResolveProjectId(organisationID, alert.ProjectId)
	legacy := state.legacy[organisationID]
	before, off := legacyDestinations(alert, legacy)

	var offTypes []string
	for _, channelType := range alertChannelTypes(alert) {
		if own, overridden := models.LegacyAlertChannel(organisationID, alert, legacy, channelType); overridden {
			plan.channels = append(plan.channels, own)
			continue
		}
		if off[channelType] {
			offTypes = append(offTypes, string(channelType))
			if policy == projectChannelsDisabledKeep {
				own, _ := models.LegacyChannel(organisationID, legacy, channelType)
				own.Name = channelType.DisplayName()
				if alert.Title != "" {
					own.Name = alert.Title + " – " + own.Name
				}
				own.ProjectId = projectID
				own.Source = models.ChannelSourceLegacyAlert
				own.LegacyKey = models.LegacyAlertChannelKey(alert.Id, channelType)
				own.Enabled = true
				plan.channels = append(plan.channels, own)
				continue
			}
		}
		channel, configured := legacyProjectChannel(organisationID, projectID, legacy, channelType)
		stored, exists := state.migrated[migratedChannelKey(channel.OrganisationId, channel.Source, channel.LegacyKey)]
		switch {
		case exists:
			plan.channels = append(plan.channels, stored)
		case configured:
			plan.channels = append(plan.channels, channel)
		}
	}
	if len(offTypes) > 0 && policy == projectChannelsDisabledSkip {
		return leave("provider switched off", offTypes)
	}

	plan.reaches = projectChannelDestinations(plan.channels, organisationID, projectID)
	missing := destinationTypesMissing(before, plan.reaches)
	extra := destinationTypesMissing(plan.reaches, before)
	if policy == projectChannelsDisabledStop {
		plan.stops = offTypes
		missing = withoutTypes(missing, offTypes)
	}
	if len(missing) > 0 || len(extra) > 0 {
		plan.detail.Missing, plan.detail.Extra = missing, extra
		return leave("destinations would change", nil)
	}
	return plan
}

func withoutTypes(types, remove []string) []string {
	kept := []string{}
	for _, value := range types {
		found := false
		for _, other := range remove {
			found = found || value == other
		}
		if !found {
			kept = append(kept, value)
		}
	}
	return kept
}

func backfillLegacyChannels(ctx context.Context, db *mongo.Database, state *projectChannelsState, report *projectChannelsReport) error {
	report.ChannelsToInsert = map[string]int{}
	report.Organisations = len(state.legacy)
	for organisationID, legacy := range state.legacy {
		for _, channelType := range models.ChannelTypes() {
			channel, configured := models.LegacyChannel(organisationID, legacy, channelType)
			if _, exists := state.migrated[migratedChannelKey(channel.OrganisationId, channel.Source, channel.LegacyKey)]; exists {
				report.ChannelsExisting++
				continue
			}
			if !configured {
				continue
			}
			report.ChannelsToInsert[string(channelType)]++
			if report.Written == nil {
				continue
			}
			if _, err := storeMigratedChannel(ctx, db, channel); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				report.Written.Errors++
				log.Printf("%s: %s channel of organisation %s failed%s", projectChannelsActor, channelType, organisationID.Hex(), projectChannelsErrorCode(err))
				continue
			}
			report.Written.Channels++
		}
	}
	return nil
}

// storeMigratedChannel upserts one migrated channel and returns it as stored.
// An organisation channel is only inserted, because the Hub API write-through
// keeps it current. An alert's own channel is refreshed: its key belongs to
// one alert, and only an alert still on the legacy path gets here.
func storeMigratedChannel(ctx context.Context, db *mongo.Database, channel models.Channel) (models.Channel, error) {
	now := time.Now().UTC()
	current := bson.M{"config": channel.Config, "enabled": channel.Enabled, "valid": channel.Valid}
	onInsert := bson.M{
		"name":            channel.Name,
		"type":            channel.Type,
		"projectId":       channel.ProjectId,
		"audit.createdAt": now,
		"audit.createdBy": projectChannelsActor,
	}
	update := bson.M{"$setOnInsert": onInsert}
	if channel.Source == models.ChannelSourceLegacyAlert {
		current["audit.updatedAt"] = now
		current["audit.updatedBy"] = projectChannelsActor
		update["$set"] = current
	} else {
		for key, value := range current {
			onInsert[key] = value
		}
	}
	filter := bson.M{"organisationId": channel.OrganisationId, "source": channel.Source, "legacyKey": channel.LegacyKey}
	var stored models.Channel
	err := db.Collection("channels").FindOneAndUpdate(ctx, filter, update,
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)).Decode(&stored)
	return stored, err
}

func backfillAlertChannels(ctx context.Context, db *mongo.Database, state *projectChannelsState, policy string, report *projectChannelsReport) error {
	report.LeftOnLegacy = map[string]int{}
	report.StartsSending = map[string]int{}
	report.StopsSending = map[string]int{}
	copies := map[string]bool{}
	for _, item := range state.alerts {
		report.Alerts++
		if !item.decodeError && item.alert.ChannelIds != nil {
			report.AlreadyConverted++
			continue
		}
		plan := planAlertChannels(state, item, policy)
		if plan.reason != "" {
			report.LeftOnLegacy[plan.reason]++
			report.Details = append(report.Details, plan.detail)
			continue
		}
		report.Convertible++
		if item.alert.ChannelsAll {
			report.AllChannels++
		}
		if len(plan.reaches) == 0 {
			report.SendsNothing++
		}
		for destination := range plan.reaches {
			switch destination.channelType {
			case models.ChannelTypeEmail, models.ChannelTypeSlack, models.ChannelTypeWebhook:
			default:
				report.StartsSending[string(destination.channelType)]++
			}
		}
		for _, channelType := range plan.stops {
			report.StopsSending[channelType]++
		}
		for _, channel := range plan.channels {
			if channel.Source == models.ChannelSourceLegacyAlert {
				report.OwnChannels++
			} else if channel.LegacyKey != models.LegacyChannelKey(channel.Type) && channel.Id.IsZero() {
				copies[migratedChannelKey(channel.OrganisationId, channel.Source, channel.LegacyKey)] = true
			}
		}
		report.ProjectCopies = len(copies)
		if report.Written == nil {
			continue
		}
		if err := convertAlert(ctx, db, state, item, plan, report.Written); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			report.Written.Errors++
			log.Printf("%s: alert %s failed%s", projectChannelsActor, item.alert.Id.Hex(), projectChannelsErrorCode(err))
		}
	}
	return nil
}

func convertAlert(ctx context.Context, db *mongo.Database, state *projectChannelsState, item projectChannelsAlert, plan projectChannelsPlan, writes *projectChannelsBackfillWrites) error {
	ids := make([]primitive.ObjectID, 0, len(plan.channels))
	stored := make([]models.Channel, 0, len(plan.channels))
	for _, channel := range plan.channels {
		if channel.Id.IsZero() {
			written, err := storeMigratedChannel(ctx, db, channel)
			if err != nil {
				return err
			}
			writes.Channels++
			state.remember(written)
			channel = written
		}
		ids = append(ids, channel.Id)
		stored = append(stored, channel)
	}
	// The write-through can store a newer provider between the read and the
	// insert. Leave the alert for the next run instead of guessing.
	projectID := models.ResolveProjectId(item.organisationID, item.alert.ProjectId)
	reaches := projectChannelDestinations(stored, item.organisationID, projectID)
	if len(destinationTypesMissing(plan.reaches, reaches)) > 0 || len(destinationTypesMissing(reaches, plan.reaches)) > 0 {
		writes.ChangedMeantime++
		return nil
	}

	result, err := db.Collection("alerts").UpdateOne(ctx, convertAlertFilter(item), convertAlertUpdate(item.alert, ids))
	if err != nil {
		return err
	}
	if result.MatchedCount == 0 {
		writes.ChangedMeantime++
		return nil
	}
	writes.Alerts++
	return nil
}

// convertAlertFilter matches the alert only while everything that decided its
// channels is still as read. An absent field must still be absent.
func convertAlertFilter(item projectChannelsAlert) bson.M {
	filter := bson.M{"_id": item.alert.Id, "channelIds": nil}
	for _, field := range append(projectChannelsSelectionFields(), "projectId") {
		if value, ok := item.raw[field]; ok {
			filter[field] = bson.M{"$eq": value}
		} else {
			filter[field] = bson.M{"$exists": false}
		}
	}
	return filter
}

// convertAlertUpdate selects ids. "All channels" of a legacy alert means the
// organisation's own providers, while with channelIds it means every channel
// of the project, including the ones made for other alerts' own addresses. So
// such an alert gets a list. channelsList then names every type, which means
// the same as channelsAll to the legacy path if channelIds is ever removed.
func convertAlertUpdate(alert models.CustomAlert, ids []primitive.ObjectID) bson.M {
	set := bson.M{"channelIds": ids}
	if alert.ChannelsAll {
		set["channelsAll"] = false
		set["channelsList"] = models.ChannelTypes()
	}
	return bson.M{"$set": set}
}

func verifyAlertChannels(state *projectChannelsState, report *projectChannelsReport) {
	outcome := &projectChannelsVerifyOutcome{}
	report.Verify = outcome
	for _, item := range state.alerts {
		report.Alerts++
		if item.decodeError || item.alert.ChannelIds == nil {
			outcome.NotConverted++
			continue
		}
		report.AlreadyConverted++
		projectID := models.ResolveProjectId(item.organisationID, item.alert.ProjectId)
		// channelsAll next to channelIds is only ever written by the editor.
		picked := item.alert.ChannelsAll
		selected := make([]models.Channel, 0, len(*item.alert.ChannelIds))
		for _, id := range *item.alert.ChannelIds {
			channel, ok := state.channels[id]
			if ok {
				selected = append(selected, channel)
				picked = picked || channel.Source == ""
			}
		}
		if item.alert.ChannelsAll {
			selected = selected[:0]
			for _, channel := range state.channels {
				selected = append(selected, channel)
			}
		}
		before, _ := legacyDestinations(item.alert, state.legacy[item.organisationID])
		after := projectChannelDestinations(selected, item.organisationID, projectID)
		missing, extra := destinationTypesMissing(before, after), destinationTypesMissing(after, before)
		switch {
		case len(missing) == 0 && len(extra) == 0:
			outcome.Same++
			continue
		case picked:
			outcome.PickedByMember++
			continue
		}
		outcome.Different++
		report.Details = append(report.Details, projectChannelsAlertDetail{
			AlertID: item.alert.Id.Hex(), OrganisationID: item.organisationID.Hex(),
			Reason: "sends elsewhere", Missing: missing, Extra: extra,
		})
	}
}

// projectChannelsErrorCode describes a write error by code only: driver
// messages can quote document values.
func projectChannelsErrorCode(err error) string {
	var writeError mongo.WriteException
	if errors.As(err, &writeError) && len(writeError.WriteErrors) > 0 {
		return fmt.Sprintf(" (code %d)", writeError.WriteErrors[0].Code)
	}
	var commandError mongo.CommandError
	if errors.As(err, &commandError) {
		return fmt.Sprintf(" (code %d)", commandError.Code)
	}
	return ""
}

func writeProjectChannelsReport(report projectChannelsReport, reportFile string) error {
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
