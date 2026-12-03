package actions

import (
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
)

// The parser had no tests before partialFilterExpression support was added. The
// first group pins the behaviour that existed then, so the shared
// splitTopLevelFields extraction cannot change how ordinary index files parse.

func TestParseKeyFieldsSingleAndCompound(t *testing.T) {
	cases := []struct {
		name string
		doc  string
		want bson.D
	}{
		{
			name: "single ascending",
			doc:  "{ _id: 1 }",
			want: bson.D{{Key: "_id", Value: int32(1)}},
		},
		{
			name: "compound mixed direction",
			doc:  "{ organisationId: 1, createdAt: -1 }",
			want: bson.D{{Key: "organisationId", Value: int32(1)}, {Key: "createdAt", Value: int32(-1)}},
		},
		{
			name: "quoted keys",
			doc:  "{ 'alert_master_user': 1, \"timestamp\": -1 }",
			want: bson.D{{Key: "alert_master_user", Value: int32(1)}, {Key: "timestamp", Value: int32(-1)}},
		},
		{
			name: "text plugin value is kept as a string",
			doc:  "{ description: 'text' }",
			want: bson.D{{Key: "description", Value: "text"}},
		},
		{
			name: "numeric constructor is unwrapped",
			doc:  "{ createdAt: NumberLong('-1') }",
			want: bson.D{{Key: "createdAt", Value: int32(-1)}},
		},
		{
			name: "empty document",
			doc:  "{}",
			want: bson.D{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := parseKeyFields(tc.doc)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("parseKeyFields(%q) = %#v, want %#v", tc.doc, got, tc.want)
			}
		})
	}
}

func TestNormalizeKeyPreservesCompoundOrder(t *testing.T) {
	forward := bson.D{{Key: "organisation_id", Value: int32(1)}, {Key: "ends_at", Value: int32(1)}}
	reverse := bson.D{{Key: "ends_at", Value: int32(1)}, {Key: "organisation_id", Value: int32(1)}}
	if got, want := normalizeKey(forward), "organisation_id:1.ends_at:1"; got != want {
		t.Fatalf("normalizeKey(forward) = %q, want %q", got, want)
	}
	if normalizeKey(forward) == normalizeKey(reverse) {
		t.Fatal("reverse-order compound index normalized as the required index")
	}
}

func TestExtractUnique(t *testing.T) {
	if extractUnique("{ v: 2, key: { slug: 1 }, name: 'slug_1', unique: true }") != true {
		t.Fatal("unique: true not detected")
	}
	if extractUnique("{ v: 2, key: { slug: 1 }, name: 'slug_1' }") != false {
		t.Fatal("absent unique reported as true")
	}
}

func TestParseIndexArrayBlockCarriesSparse(t *testing.T) {
	specs := parseIndexArrayBlock([]string{
		"[",
		"{ v: 2, key: { timestamp: 1 }, name: 'timestamp_1' },",
		"{",
		"  v: 2,",
		"  key: { eventId: 1 },",
		"  name: 'audit_event_source_event_id',",
		"  unique: true,",
		"  sparse: true",
		"}",
		"]",
	})
	if len(specs) != 2 {
		t.Fatalf("parsed %d specs, want 2", len(specs))
	}
	if specs[0].Sparse {
		t.Fatal("index without sparse reported as sparse")
	}
	if !specs[1].Unique || !specs[1].Sparse {
		t.Fatalf("eventId spec = %+v, want unique and sparse", specs[1])
	}
	if got := describeIndexOptions(specs[1]); got != "sparse" {
		t.Fatalf("describeIndexOptions = %q, want sparse", got)
	}
}

// Every shipped index set declares the audit source-event index as sparse:
// audit_events holds older events without an eventId, so a plain unique index
// cannot be built there.
func TestShippedIndexFilesDeclareSparseAuditEventId(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("..", "indexes", "*.txt"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no index files found: %v", err)
	}
	for _, file := range files {
		byCollection, err := loadCanonicalIndexSpecsFromFile(file)
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		for _, spec := range byCollection["audit_events"] {
			if spec.Name == "audit_event_source_event_id" && (!spec.Unique || !spec.Sparse) {
				t.Fatalf("%s: audit_event_source_event_id = %+v, want unique and sparse", file, spec)
			}
		}
	}
}

func TestIndexSpecMatchesSparse(t *testing.T) {
	keys := bson.D{{Key: "eventId", Value: int32(1)}}
	required := IndexSpec{Key: keys, Unique: true, Sparse: true}
	if !indexSpecMatches(required, IndexSpec{Key: keys, Unique: true, Sparse: true}) {
		t.Fatal("sparse unique index did not match")
	}
	if indexSpecMatches(required, IndexSpec{Key: keys, Unique: true}) {
		t.Fatal("plain unique index satisfied sparse contract")
	}
}

func TestIndexSpecMatchesOptions(t *testing.T) {
	keys := bson.D{{Key: "organisationId", Value: int32(1)}, {Key: "projectId", Value: int32(1)}}
	partial := bson.M{"projectId": bson.M{"$type": "objectId"}}
	required := IndexSpec{Key: keys, Unique: true, PartialFilterExpression: partial}
	if !indexSpecMatches(required, IndexSpec{Key: keys, Unique: true, PartialFilterExpression: partial}) {
		t.Fatal("exact index contract did not match")
	}
	if indexSpecMatches(required, IndexSpec{Key: keys, PartialFilterExpression: partial}) {
		t.Fatal("non-unique index satisfied unique contract")
	}
	if indexSpecMatches(required, IndexSpec{Key: keys, Unique: true}) {
		t.Fatal("full index satisfied partial contract")
	}
}

func TestRedactMongoURI(t *testing.T) {
	tests := map[string]string{
		"mongodb+srv://user:secret@example.mongodb.net/?retryWrites=true": "mongodb+srv://<redacted>",
		"mongodb://user:secret@localhost:27017/database":                  "mongodb://<redacted>",
		"not-a-mongodb-uri": "<redacted>",
	}
	for input, want := range tests {
		if got := redactMongoURI(input); got != want {
			t.Errorf("redactMongoURI(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestExtractKeyDocStopsAtBalancedBrace(t *testing.T) {
	obj := "{ v: 2, key: { organisationId: 1, slug: 1 }, name: 'organisationId_1_slug_1' }"
	if got, want := extractKeyDoc(obj), "{ organisationId: 1, slug: 1 }"; got != want {
		t.Fatalf("extractKeyDoc = %q, want %q", got, want)
	}
}

// Partial filter expressions.

func TestExtractPartialFilterExpression(t *testing.T) {
	obj := "{ v: 2, key: { slug: 1 }, name: 'slug_1', unique: true, " +
		"partialFilterExpression: { slug: { $exists: true, $type: 'string' } } }"

	got := extractPartialFilterExpression(obj)
	want := "{ slug: { $exists: true, $type: 'string' } }"
	if got != want {
		t.Fatalf("extractPartialFilterExpression = %q, want %q", got, want)
	}

	if extractPartialFilterExpression("{ v: 2, key: { slug: 1 }, name: 'slug_1' }") != "" {
		t.Fatal("absent partialFilterExpression reported as present")
	}
}

func TestParseFilterDocPreservesTypes(t *testing.T) {
	// The organisation slug filter is the reason this parser exists:
	// parseKeyFields would flatten the nested operator document to slug:1.
	got := parseFilterDoc("{ slug: { $exists: true, $type: 'string' } }")
	want := bson.M{"slug": bson.M{"$exists": true, "$type": "string"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("parseFilterDoc = %#v, want %#v", got, want)
	}
}

func TestParseFilterDocValueTypes(t *testing.T) {
	got := parseFilterDoc("{ enabled: false, retries: 3, state: 'active', nested: { $gt: 0 } }")
	want := bson.M{
		"enabled": false,
		"retries": int32(3),
		"state":   "active",
		"nested":  bson.M{"$gt": int32(0)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("parseFilterDoc = %#v, want %#v", got, want)
	}
}

func TestParseFilterDocRejectsNonDocument(t *testing.T) {
	if got := parseFilterDoc(""); got != nil {
		t.Fatalf("parseFilterDoc(\"\") = %#v, want nil", got)
	}
	if got := parseFilterDoc("{ slug: 1"); got != nil {
		t.Fatalf("unbalanced document parsed as %#v, want nil", got)
	}
}

func TestParseIndexArrayBlockCarriesPartialFilter(t *testing.T) {
	block := []string{
		"[",
		"{ v: 2, key: { _id: 1 }, name: '_id_' },",
		"{ v: 2, key: { slug: 1 }, name: 'slug_1', unique: true, partialFilterExpression: { slug: { $exists: true, $type: 'string' } } }",
		"]",
	}

	specs := parseIndexArrayBlock(block)
	if len(specs) != 2 {
		t.Fatalf("parsed %d specs, want 2", len(specs))
	}

	if specs[0].PartialFilterExpression != nil {
		t.Fatalf("_id_ carries a partial filter: %#v", specs[0].PartialFilterExpression)
	}

	slugSpec := specs[1]
	if slugSpec.Name != "slug_1" || !slugSpec.Unique {
		t.Fatalf("slug spec = %+v, want name slug_1 and unique", slugSpec)
	}
	want := bson.M{"slug": bson.M{"$exists": true, "$type": "string"}}
	if !reflect.DeepEqual(slugSpec.PartialFilterExpression, want) {
		t.Fatalf("slug partial filter = %#v, want %#v", slugSpec.PartialFilterExpression, want)
	}
}

// The shipped indexes file is the contract the checker actually applies, so it
// is asserted directly rather than through a fixture.

func TestShippedIndexFileDeclaresSlugIndexes(t *testing.T) {
	path := filepath.Join("..", "indexes", "hub-20-08-2026.txt")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("indexes file missing: %v", err)
	}

	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}

	slugFilter := bson.M{"slug": bson.M{"$exists": true, "$type": "string"}}

	// organisation {slug: 1}: the partial filter is mandatory here. Organisation
	// slugs are omitempty, so a plain unique index fails to build the moment two
	// organisations have no slug key.
	orgSpec := findSpecByKey(t, canonical["organisation"], "slug:1")
	if !orgSpec.Unique {
		t.Fatal("organisation slug index is not unique")
	}
	if !reflect.DeepEqual(orgSpec.PartialFilterExpression, slugFilter) {
		t.Fatalf("organisation slug partial filter = %#v, want %#v", orgSpec.PartialFilterExpression, slugFilter)
	}

	// project {organisationId: 1, slug: 1}: matches ensureProjectIndexes exactly.
	// A plain unique index on the same keys is a different index, and Mongo
	// rejects the second definition with IndexOptionsConflict.
	projSpec := findSpecByKey(t, canonical["project"], "organisationId:1.slug:1")
	if !projSpec.Unique {
		t.Fatal("project slug index is not unique")
	}
	if !reflect.DeepEqual(projSpec.PartialFilterExpression, slugFilter) {
		t.Fatalf("project slug partial filter = %#v, want %#v", projSpec.PartialFilterExpression, slugFilter)
	}

	// The listing index the bootstrap preflight also requires.
	findSpecByKey(t, canonical["project"], "organisationId:1")
}

func TestSubscriptionOwnershipIndexFileDeclaresOrderedContracts(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-subscription-ownership-21-08-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}

	want := []IndexSpec{
		{
			Name: "ends_at_1",
			Key:  bson.D{{Key: "ends_at", Value: int32(1)}},
		},
		{
			Name: "organisation_id_1_ends_at_1",
			Key:  bson.D{{Key: "organisation_id", Value: int32(1)}, {Key: "ends_at", Value: int32(1)}},
		},
		{
			Name: "user_id_1_ends_at_1",
			Key:  bson.D{{Key: "user_id", Value: int32(1)}, {Key: "ends_at", Value: int32(1)}},
		},
		{
			Name: "organisation_id_1_updated_at_-1_created_at_-1__id_-1",
			Key: bson.D{
				{Key: "organisation_id", Value: int32(1)},
				{Key: "updated_at", Value: int32(-1)},
				{Key: "created_at", Value: int32(-1)},
				{Key: "_id", Value: int32(-1)},
			},
		},
	}
	if got := canonical["subscriptions"]; !reflect.DeepEqual(got, want) {
		t.Fatalf("subscription ownership indexes = %#v, want %#v", got, want)
	}
}

func TestAlertOwnershipIndexFileDeclaresOrderedContracts(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-alert-ownership-21-08-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}

	want := []IndexSpec{
		{Name: "organisationId_1_projectId_1_enabled_1", Key: bson.D{{Key: "organisationId", Value: int32(1)}, {Key: "projectId", Value: int32(1)}, {Key: "enabled", Value: int32(1)}}},
		{Name: "master_user_id_1_projectId_1_enabled_1", Key: bson.D{{Key: "master_user_id", Value: int32(1)}, {Key: "projectId", Value: int32(1)}, {Key: "enabled", Value: int32(1)}}},
		{Name: "user_id_1_projectId_1_enabled_1", Key: bson.D{{Key: "user_id", Value: int32(1)}, {Key: "projectId", Value: int32(1)}, {Key: "enabled", Value: int32(1)}}},
		{Name: "master_user_id_1_enabled_1", Key: bson.D{{Key: "master_user_id", Value: int32(1)}, {Key: "enabled", Value: int32(1)}}},
	}
	if got := canonical["alerts"]; !reflect.DeepEqual(got, want) {
		t.Fatalf("alert ownership indexes = %#v, want %#v", got, want)
	}
}

func TestDeviceScopeIndexFileDeclaresCanonicalAndLegacyContracts(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-device-scope-25-08-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}

	want := []IndexSpec{
		{
			Name: "organisationId_1_projectId_1_key_1",
			Key: bson.D{
				{Key: "organisationId", Value: int32(1)},
				{Key: "projectId", Value: int32(1)},
				{Key: "key", Value: int32(1)},
			},
		},
		{
			Name: "organisationId_1_projectId_1_key_1_analytics.cloudpublickey_1",
			Key: bson.D{
				{Key: "organisationId", Value: int32(1)},
				{Key: "projectId", Value: int32(1)},
				{Key: "key", Value: int32(1)},
				{Key: "analytics.cloudpublickey", Value: int32(1)},
			},
		},
		{
			Name: "key_1_analytics.cloudpublickey_1",
			Key: bson.D{
				{Key: "key", Value: int32(1)},
				{Key: "analytics.cloudpublickey", Value: int32(1)},
			},
		},
		{
			Name: "key_1_user_id_1",
			Key: bson.D{
				{Key: "key", Value: int32(1)},
				{Key: "user_id", Value: int32(1)},
			},
		},
		{
			Name: "key_1_user_id_1_analytics.cloudpublickey_1",
			Key: bson.D{
				{Key: "key", Value: int32(1)},
				{Key: "user_id", Value: int32(1)},
				{Key: "analytics.cloudpublickey", Value: int32(1)},
			},
		},
	}
	if got := canonical["devices"]; !reflect.DeepEqual(got, want) {
		t.Fatalf("device scope indexes = %#v, want %#v", got, want)
	}
	for _, spec := range canonical["devices"] {
		if spec.Unique {
			t.Fatalf("device scope index %q must remain non-unique before reconciliation", spec.Name)
		}
	}
	wantUsers := []IndexSpec{{
		Name: "amazon_access_key_id_1",
		Key:  bson.D{{Key: "amazon_access_key_id", Value: int32(1)}},
	}}
	if got := canonical["users"]; !reflect.DeepEqual(got, wantUsers) {
		t.Fatalf("cloud-key user indexes = %#v, want %#v", got, wantUsers)
	}
}

func TestMarkerOwnershipIndexFileDeclaresOrderedContracts(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-marker-ownership-27-08-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}

	wantCollections := []string{
		"marker_category_options", "marker_event_option_ranges", "marker_event_options",
		"marker_option_ranges", "marker_options", "marker_tag_option_ranges",
		"marker_tag_options", "markers",
	}
	gotCollections := make([]string, 0, len(canonical))
	for collection := range canonical {
		gotCollections = append(gotCollections, collection)
	}
	sort.Strings(gotCollections)
	if !reflect.DeepEqual(gotCollections, wantCollections) {
		t.Fatalf("marker index collections = %#v, want %#v", gotCollections, wantCollections)
	}

	markerSpecs := canonical["markers"]
	if len(markerSpecs) != 4 ||
		normalizeKey(markerSpecs[0].Key) != "organisationId:1.projectId:1.startTimestamp:-1._id:-1" ||
		normalizeKey(markerSpecs[3].Key) != "organisationId:1.projectId:1.deviceId:1.startTimestamp:-1._id:-1" {
		t.Fatalf("marker index specs = %#v", markerSpecs)
	}
	for _, collection := range []string{"marker_options", "marker_tag_options", "marker_event_options", "marker_category_options"} {
		specs := canonical[collection]
		if len(specs) != 2 || !specs[0].Unique || normalizeKey(specs[0].Key) != "organisationId:1.projectId:1.value:1" || normalizeKey(specs[1].Key) != "organisationId:1.projectId:1.updatedAt:-1._id:-1" {
			t.Fatalf("%s index specs = %#v", collection, specs)
		}
	}
	if specs := canonical["marker_option_ranges"]; len(specs) != 6 ||
		normalizeKey(specs[2].Key) != "organisationId:1.projectId:1.value:1.deviceKey:1.start:1.end:1" ||
		normalizeKey(specs[4].Key) != "organisationId:1.projectId:1.deviceId:1.start:1._id:1" ||
		normalizeKey(specs[5].Key) != "organisationId:1.projectId:1.deviceKey:1.start:1._id:1" {
		t.Fatalf("marker range index specs = %#v", specs)
	}
}

func TestMediaProjectScopeIndexFileDeclaresOrderedContract(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-media-project-scope-11-09-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}

	specs := canonical["media"]
	if len(specs) != 2 ||
		normalizeKey(specs[0].Key) != "organisationId:1.projectId:1.startTimestamp:-1._id:-1" ||
		normalizeKey(specs[1].Key) != "organisationId:1.projectId:1.deviceKey:1.startTimestamp:1._id:1" {
		t.Fatalf("media index specs = %#v", specs)
	}
	if specs[0].Unique || specs[1].Unique {
		t.Fatal("media project scope indexes must be non-unique")
	}
}

func TestMarkerCategoryOptionsIndexFileDeclaresDurationContract(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-marker-category-options-04-10-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}

	specs := canonical["markers"]
	if len(canonical) != 1 || len(specs) != 1 ||
		normalizeKey(specs[0].Key) != "organisationId:1.projectId:1.duration:1.startTimestamp:1" ||
		specs[0].Name != "organisationId_1_projectId_1_duration_1_startTimestamp_1" ||
		specs[0].Unique {
		t.Fatalf("marker category options index specs = %#v", canonical)
	}
}

func TestMarkerOptionRangesTimelineIndexFileDeclaresSortContract(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-marker-option-ranges-timeline-05-10-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}

	specs := canonical["marker_option_ranges"]
	if len(canonical) != 1 || len(specs) != 1 ||
		normalizeKey(specs[0].Key) != "organisationId:1.start:1._id:1.deviceKey:1.projectId:1.end:1" ||
		specs[0].Name != "organisationId_1_start_1__id_1_deviceKey_1_projectId_1_end_1" ||
		specs[0].Unique {
		t.Fatalf("marker option ranges timeline index specs = %#v", canonical)
	}
}

func TestGroupSiteDeviceLookupIndexFileDeclaresOwnershipArms(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-group-site-device-lookup-05-10-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}
	if len(canonical) != 2 {
		t.Fatalf("collections = %#v", canonical)
	}
	for _, collection := range []string{"groups", "sites"} {
		specs := canonical[collection]
		if len(specs) != 2 {
			t.Fatalf("%s specs = %#v", collection, specs)
		}
		canonicalArm := findSpecByKey(t, specs, "organisationId:1.projectId:1.devices:1")
		legacyArm := findSpecByKey(t, specs, "user_id:1.projectId:1.devices:1")
		if canonicalArm.Name != "organisationId_1_projectId_1_devices_1" || canonicalArm.Unique ||
			legacyArm.Name != "user_id_1_projectId_1_devices_1" || legacyArm.Unique {
			t.Fatalf("%s specs = %#v", collection, specs)
		}
	}
}

func TestWorkflowDeviceGroupsIndexFileDeclaresOwnershipArms(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-workflow-device-groups-08-10-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}
	if len(canonical) != 2 {
		t.Fatalf("collections = %#v", canonical)
	}
	for collection, field := range map[string]string{"sites": "groups", "groups": "sites"} {
		specs := canonical[collection]
		if len(specs) != 2 {
			t.Fatalf("%s specs = %#v", collection, specs)
		}
		canonicalArm := findSpecByKey(t, specs, "organisationId:1.projectId:1."+field+":1")
		legacyArm := findSpecByKey(t, specs, "user_id:1.projectId:1."+field+":1")
		if canonicalArm.Name != "organisationId_1_projectId_1_"+field+"_1" || canonicalArm.Unique ||
			legacyArm.Name != "user_id_1_projectId_1_"+field+"_1" || legacyArm.Unique {
			t.Fatalf("%s specs = %#v", collection, specs)
		}
	}
}

func TestMediaForwardableIndexFileDeclaresPartialMetadataIndex(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-media-forwardable-26-10-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}
	specs := canonical["media"]
	if len(canonical) != 1 || len(specs) != 1 {
		t.Fatalf("collections = %#v", canonical)
	}
	spec := findSpecByKey(t, specs, "organisationId:1.projectId:1.storageSolution:1.startTimestamp:-1._id:-1")
	want := bson.M{"storageSolution": "metadata"}
	if spec.Name != "media_forwardable_start_id" || spec.Unique ||
		!reflect.DeepEqual(spec.PartialFilterExpression, want) {
		t.Fatalf("forwardable spec = %#v", spec)
	}
}

func TestChannelsIndexFileDeclaresLegacyUpsertKey(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-channels-20-10-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}
	specs := canonical["channels"]
	if len(canonical) != 1 || len(specs) != 2 {
		t.Fatalf("collections = %#v", canonical)
	}
	listing := findSpecByKey(t, specs, "organisationId:1.projectId:1")
	if listing.Name != "organisationId_1_projectId_1" || listing.Unique || listing.PartialFilterExpression != nil {
		t.Fatalf("listing spec = %#v", listing)
	}
	legacy := findSpecByKey(t, specs, "organisationId:1.source:1.legacyKey:1")
	want := bson.M{"source": bson.M{"$exists": true, "$type": "string"}}
	if legacy.Name != "organisationId_1_source_1_legacyKey_1" || !legacy.Unique ||
		!reflect.DeepEqual(legacy.PartialFilterExpression, want) {
		t.Fatalf("legacy upsert spec = %#v", legacy)
	}
}

func TestAuditExportCursorIndexFileDeclaresTieBreakSort(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-audit-export-cursor-02-11-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}
	specs := canonical["audit_events"]
	if len(canonical) != 1 || len(specs) != 1 {
		t.Fatalf("collections = %#v", canonical)
	}
	cursor := findSpecByKey(t, specs, "schemaVersion:1.organisationId:1.timestamp:-1._id:-1")
	if cursor.Name != "audit_event_v1_org_timestamp_id" || cursor.Unique || cursor.PartialFilterExpression != nil {
		t.Fatalf("cursor spec = %#v", cursor)
	}
}

func findSpecByKey(t *testing.T, specs []IndexSpec, normalized string) IndexSpec {
	t.Helper()
	for _, s := range specs {
		if normalizeKey(s.Key) == normalized {
			return s
		}
	}
	t.Fatalf("no index with key %q among %d specs", normalized, len(specs))
	return IndexSpec{}
}

func TestDescribePartialFilterIsStable(t *testing.T) {
	filter := bson.M{"slug": bson.M{"$type": "string", "$exists": true}}
	want := "{slug: {$exists: true, $type: string}}"
	for i := 0; i < 8; i++ {
		if got := describePartialFilter(filter); got != want {
			t.Fatalf("describePartialFilter = %q, want %q", got, want)
		}
	}
	if got := describePartialFilter(nil); got != "-" {
		t.Fatalf("describePartialFilter(nil) = %q, want %q", got, "-")
	}
}

func TestParseCollation(t *testing.T) {
	cases := []struct {
		doc  string
		want *IndexCollation
	}{
		{"{ locale: 'en', strength: 2 }", &IndexCollation{Locale: "en", Strength: 2}},
		{"{ locale: 'nl' }", &IndexCollation{Locale: "nl", Strength: 3}},
		{"{ locale: 'simple' }", nil},
		{"{ strength: 2 }", nil},
		{"", nil},
	}
	for _, c := range cases {
		if got := parseCollation(c.doc); !reflect.DeepEqual(got, c.want) {
			t.Errorf("parseCollation(%q) = %#v, want %#v", c.doc, got, c.want)
		}
	}
}

func TestIndexSpecMatchesCollation(t *testing.T) {
	keys := bson.D{{Key: "organisationId", Value: int32(1)}, {Key: "name", Value: int32(1)}}
	required := IndexSpec{Key: keys, Unique: true, Collation: &IndexCollation{Locale: "en", Strength: 2}}
	if !indexSpecMatches(required, IndexSpec{Key: keys, Unique: true, Collation: &IndexCollation{Locale: "en", Strength: 2}}) {
		t.Fatal("exact collation did not match")
	}
	if indexSpecMatches(required, IndexSpec{Key: keys, Unique: true}) {
		t.Fatal("binary index satisfied a case-insensitive contract")
	}
	if indexSpecMatches(required, IndexSpec{Key: keys, Unique: true, Collation: &IndexCollation{Locale: "en", Strength: 3}}) {
		t.Fatal("case-sensitive collation satisfied a strength 2 contract")
	}
	if indexSpecMatches(IndexSpec{Key: keys, Unique: true}, IndexSpec{Key: keys, Unique: true, Collation: &IndexCollation{Locale: "en", Strength: 2}}) {
		t.Fatal("collated index satisfied a binary contract")
	}
}

func TestRBACTeamsIndexFileDeclaresUniqueContracts(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-rbac-teams-05-11-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}
	if len(canonical) != 3 || len(canonical["teams"]) != 2 || len(canonical["team_members"]) != 2 || len(canonical["role_assignments"]) != 3 {
		t.Fatalf("collections = %#v", canonical)
	}

	name := findSpecByKey(t, canonical["teams"], "organisationId:1.name:1")
	if !name.Unique || name.PartialFilterExpression != nil || !reflect.DeepEqual(name.Collation, &IndexCollation{Locale: "en", Strength: 2}) {
		t.Fatalf("team name spec = %#v", name)
	}
	group := findSpecByKey(t, canonical["teams"], "organisationId:1.identityProvider.provider:1.identityProvider.externalGroupId:1")
	if !group.Unique || group.Collation != nil || !reflect.DeepEqual(group.PartialFilterExpression, bson.M{"source": "identityProvider"}) {
		t.Fatalf("team group spec = %#v", group)
	}

	if member := findSpecByKey(t, canonical["team_members"], "teamId:1.userId:1"); !member.Unique {
		t.Fatalf("team member spec = %#v", member)
	}
	if lookup := findSpecByKey(t, canonical["team_members"], "organisationId:1.userId:1"); lookup.Unique {
		t.Fatalf("team member lookup spec = %#v", lookup)
	}

	slot := findSpecByKey(t, canonical["role_assignments"], "organisationId:1.principal.type:1.principal.id:1.roleId:1.scope.projectId:1")
	if !slot.Unique || slot.PartialFilterExpression != nil {
		t.Fatalf("assignment slot spec = %#v", slot)
	}
	for _, key := range []string{"organisationId:1.scope.projectId:1", "organisationId:1.roleId:1"} {
		if spec := findSpecByKey(t, canonical["role_assignments"], key); spec.Unique {
			t.Fatalf("%s spec = %#v", key, spec)
		}
	}
}

func TestRBACRolesInvitationsIndexFileDeclaresUniqueContracts(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-rbac-roles-invitations-16-11-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}
	if len(canonical) != 2 || len(canonical["organisation_roles"]) != 1 || len(canonical["organisation_invitations"]) != 3 {
		t.Fatalf("collections = %#v", canonical)
	}
	name := findSpecByKey(t, canonical["organisation_roles"], "organisationId:1.name:1")
	// Custom roles only: a built-in role copy stores no name.
	if !name.Unique || !reflect.DeepEqual(name.PartialFilterExpression, bson.M{"kind": "custom"}) || !reflect.DeepEqual(name.Collation, &IndexCollation{Locale: "en", Strength: 2}) {
		t.Fatalf("role name spec = %#v", name)
	}
	if token := findSpecByKey(t, canonical["organisation_invitations"], "tokenHash:1"); !token.Unique || token.Collation != nil {
		t.Fatalf("invitation token spec = %#v", token)
	}
	for _, key := range []string{"organisationId:1.email:1.status:1", "email:1.status:1"} {
		if spec := findSpecByKey(t, canonical["organisation_invitations"], key); spec.Unique {
			t.Fatalf("%s spec = %#v", key, spec)
		}
	}

	// The Hub snapshot holds the same contracts.
	snapshot, err := loadCanonicalIndexSpecsFromFile(filepath.Join("..", "indexes", "hub-19-10-2026.txt"))
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	for collection, specs := range canonical {
		for _, spec := range specs {
			found := false
			for _, candidate := range snapshot[collection] {
				if reflect.DeepEqual(candidate, spec) {
					found = true
				}
			}
			if !found {
				t.Errorf("hub-19-10-2026 lacks %s %#v", collection, spec)
			}
		}
	}
}

func TestIdentityProvidersIndexFileDeclaresUniqueContracts(t *testing.T) {
	path := filepath.Join("..", "indexes", "migration-hub-identity-providers-25-11-2026.txt")
	canonical, err := loadCanonicalIndexSpecsFromFile(path)
	if err != nil {
		t.Fatalf("loadCanonicalIndexSpecsFromFile: %v", err)
	}
	if len(canonical) != 5 || len(canonical["identity_provider_connections"]) != 2 || len(canonical["identity_links"]) != 3 || len(canonical["identity_sign_ins"]) != 1 ||
		len(canonical["identity_provider_scim_users"]) != 3 || len(canonical["identity_provider_scim_groups"]) != 3 {
		t.Fatalf("collections = %#v", canonical)
	}
	// Connection names compare ignoring case within an organisation.
	name := findSpecByKey(t, canonical["identity_provider_connections"], "organisationId:1.name:1")
	if !name.Unique || !reflect.DeepEqual(name.Collation, &IndexCollation{Locale: "en", Strength: 2}) {
		t.Fatalf("connection name spec = %#v", name)
	}
	// One account per (connection, subject), one link per (connection, account).
	for _, key := range []string{"connectionId:1.subject:1", "connectionId:1.userId:1"} {
		if spec := findSpecByKey(t, canonical["identity_links"], key); !spec.Unique || spec.Collation != nil {
			t.Fatalf("%s spec = %#v", key, spec)
		}
	}
	if spec := findSpecByKey(t, canonical["identity_links"], "userId:1"); spec.Unique {
		t.Fatalf("link lookup spec = %#v", spec)
	}
	// A SCIM token finds one connection; SCIM users are unique per connection
	// by external id (when sent) and by user name ignoring case.
	if token := findSpecByKey(t, canonical["identity_provider_connections"], "scim.tokenHash:1"); !token.Unique || token.PartialFilterExpression == nil {
		t.Fatalf("SCIM token spec = %#v", token)
	}
	if external := findSpecByKey(t, canonical["identity_provider_scim_users"], "connectionId:1.externalId:1"); !external.Unique || external.PartialFilterExpression == nil {
		t.Fatalf("SCIM external id spec = %#v", external)
	}
	if name := findSpecByKey(t, canonical["identity_provider_scim_users"], "connectionId:1.userName:1"); !name.Unique || !reflect.DeepEqual(name.Collation, &IndexCollation{Locale: "en", Strength: 2}) {
		t.Fatalf("SCIM user name spec = %#v", name)
	}
	// SCIM groups are unique per connection by external id (when sent);
	// display names may repeat and are looked up ignoring case.
	if external := findSpecByKey(t, canonical["identity_provider_scim_groups"], "connectionId:1.externalId:1"); !external.Unique || external.PartialFilterExpression == nil {
		t.Fatalf("SCIM group external id spec = %#v", external)
	}
	if name := findSpecByKey(t, canonical["identity_provider_scim_groups"], "connectionId:1.displayName:1"); name.Unique || !reflect.DeepEqual(name.Collation, &IndexCollation{Locale: "en", Strength: 2}) {
		t.Fatalf("SCIM group name spec = %#v", name)
	}
	// Pending sign-ins expire on their own.
	if spec := findSpecByKey(t, canonical["identity_sign_ins"], "expiresAt:1"); spec.ExpireAfterSeconds == nil || *spec.ExpireAfterSeconds != 0 {
		t.Fatalf("sign-in TTL spec = %#v", spec)
	}
}

// A TTL index is declared with expireAfterSeconds; an index on the same key
// without it (or with another TTL) does not satisfy it, so the checker no
// longer reports a plain index as the TTL one.
func TestTTLIndexesAreParsedAndCompared(t *testing.T) {
	specs := parseIndexArrayBlock([]string{
		"[",
		"  { v: 2, key: { expiresAt: 1 }, name: 'ttl', expireAfterSeconds: 0 },",
		"  { v: 2, key: { createdAt: 1 }, name: 'ttl_hour', expireAfterSeconds: 3600 },",
		"  { v: 2, key: { plain: 1 }, name: 'plain' }",
		"]",
	})
	if len(specs) != 3 || specs[0].ExpireAfterSeconds == nil || *specs[0].ExpireAfterSeconds != 0 ||
		specs[1].ExpireAfterSeconds == nil || *specs[1].ExpireAfterSeconds != 3600 || specs[2].ExpireAfterSeconds != nil {
		t.Fatalf("specs %#v", specs)
	}
	zero, hour := int32(0), int32(3600)
	key := bson.D{{Key: "expiresAt", Value: int32(1)}}
	if !indexSpecMatches(IndexSpec{Key: key, ExpireAfterSeconds: &zero}, IndexSpec{Key: key, ExpireAfterSeconds: &zero}) {
		t.Fatal("same TTL does not match")
	}
	if indexSpecMatches(IndexSpec{Key: key, ExpireAfterSeconds: &zero}, IndexSpec{Key: key}) {
		t.Fatal("plain index satisfied a TTL contract")
	}
	if indexSpecMatches(IndexSpec{Key: key, ExpireAfterSeconds: &zero}, IndexSpec{Key: key, ExpireAfterSeconds: &hour}) {
		t.Fatal("other TTL satisfied the contract")
	}
	if got := describeIndexOptions(IndexSpec{Key: key, ExpireAfterSeconds: &hour}); !strings.Contains(got, "ttl 3600s") {
		t.Fatalf("description %q", got)
	}
}
