package sql

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jleight/meshcore-archive/internal/config"
)

func duckdbPath(t *testing.T) string {
	t.Helper()
	if p := os.Getenv("DUCKDB"); p != "" {
		return p
	}
	p, err := exec.LookPath("duckdb")
	if err != nil {
		t.Skip("duckdb CLI not found; set DUCKDB to run")
	}
	return p
}

// Packets as real observers reported them, each with its quirks, plus two
// made up to cover a direct route and a truncated packet. The views must
// decode them all from raw, ignoring the observers' own fields.
func TestPacketsDecode(t *testing.T) {
	duckdb := duckdbPath(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "messages", "date=2026-11-29", "20.parquet")
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		t.Fatal(err)
	}

	type row struct{ origin, ts, route, raw string }
	rows := []row{
		// Transport-flood advert, labelled F by the observer, with 2-byte
		// path hashes, a location and a name.
		{"advert", "2026-11-29T20:56:14.807864Z", "F", "10F18B000040F9B0E5717CA3BB79B2C0928596A3656558B875AC4C1AF94E9785BB0815DD1B5C64910C6BD6D6EF558EB4AFDD0804F9437DA38477010326D0BBCB6AD720B71B17F4A60D612DC4EDA51935A8A53A12808B17B69FE2A110265F81630F72A6CC1C1EF1CD490F92B4029702B0B670FB4F737765676F5F3177207C20434E596D657368636F7265"},
		// Lowercase hex with 3-byte path hashes, and a timestamp with no
		// offset (local time).
		{"channel", "2026-11-29T15:54:57.058940", "F", "15860296c439fc9a6190e17d0a5b17918d99a8869955ae1318e72f591cf2a74bd8fb427cbf65fbced4c44ee250e6aa77530f65500a2ea6d25083ecf7f35dcdbd24da87fd0ff2be96ff4fe73f5c141712a9dee9055ce987"},
		// Transport-flood channel message, labelled F, two 2-byte hops.
		{"transport", "2026-11-29T20:54:52+00:00", "F", "149C1900004224C82ADB811A579F07D40D9BCDC9AF9F57452D486E4D48BDBEF6191AC55F90B37D32E2BD27CB9A"},
		// Direct text message with one hop of route left.
		{"direct", "2026-11-29T20:55:00Z", "D", "0A01ABE4E9DEADBEEF"},
		// Path length says 5 hops but the packet ends after 2 bytes.
		{"truncated", "2026-11-29T20:55:00Z", "F", "1505AABB"},
	}
	var values []string
	for _, r := range rows {
		payload := `{"timestamp":"` + r.ts + `"}`
		values = append(values, "('"+strings.Join([]string{r.origin, r.route, r.raw, payload}, "','")+"')")
	}

	setup := `
COPY (
    SELECT
        TIMESTAMPTZ '2026-11-29 20:56:15Z' AS received_at,
        NULL::TIMESTAMPTZ AS event_at,
        'BUF' AS region, origin AS origin_id, origin, 'packets' AS kind,
        'meshcore/BUF/' || origin || '/packets' AS topic,
        ['b'] AS brokers, 1 AS copies, false AS retained,
        'H' AS packet_hash, 0::UTINYINT AS packet_type, route,
        0::USMALLINT AS len, 0::USMALLINT AS payload_len, raw,
        1.5 AS snr, -90::SMALLINT AS rssi, NULL::SMALLINT AS score, 'rx' AS direction,
        payload, NULL::VARCHAR AS payload_b64
    FROM (VALUES ` + strings.Join(values, ", ") + `) t(origin, route, raw, payload)
) TO '` + file + `' (FORMAT parquet);
SET VARIABLE meshcore_files = ['` + file + `'];
SET TimeZone = 'UTC';
`
	query := `
SELECT origin, route, transport_codes, path_hash_size, path_hops, path, last_hop,
       len, payload_len, channel_hash, dest_hash, src_hash,
       adv_role, adv_name, adv_lat, adv_lon, event_at, event_tz_assumed, valid
FROM packets ORDER BY origin;`

	// Every row is in region BUF; YYZ's override must not apply to it.
	cfg := &config.Archive{
		TimeZone:        "America/New_York",
		RegionTimeZones: map[string]string{"YYZ": "Asia/Tokyo"},
	}
	out, err := exec.Command(duckdb, "-no-agent", "-csv", "-noheader", "-c", setup+Views(cfg)+query).CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %s", err, out)
	}
	got := strings.Split(strings.TrimSpace(string(out)), "\n")
	want := []string{
		`advert,transport_flood,F18B0000,2,0,[],NULL,138,132,NULL,NULL,NULL,repeater,Oswego_1w | CNYmeshcore,43.45106,-76.49928,2026-11-29 20:56:14.807864+00,false,true`,
		`channel,flood,NULL,3,6,"[0296C4, 39FC9A, 6190E1, 7D0A5B, 17918D, 99A886]",99A886,87,67,99,NULL,NULL,NULL,NULL,NULL,NULL,2026-11-29 20:54:57.05894+00,true,true`,
		`direct,direct,NULL,1,1,[AB],NULL,9,6,NULL,E4,E9,NULL,NULL,NULL,NULL,2026-11-29 20:55:00+00,false,true`,
		`transport,transport_flood,9C190000,2,2,"[24C8, 2ADB]",2ADB,45,35,81,NULL,NULL,NULL,NULL,NULL,NULL,2026-11-29 20:54:52+00,false,true`,
		`truncated,flood,NULL,NULL,NULL,NULL,NULL,4,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,2026-11-29 20:55:00+00,false,false`,
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows, want %d:\n%s", len(got), len(want), out)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d:\n got %s\nwant %s", i, got[i], want[i])
		}
	}
}

// The channels view names configured channels by hash, with the keys anyone
// could derive, and private keys only when publishing them is turned on.
func TestChannels(t *testing.T) {
	duckdb := duckdbPath(t)
	secret := "0123456789abcdef0123456789abcdef"
	test := "9cd8fcf22a47333b591d96a2b848b73f" // first 16 bytes of sha256("#test")
	for _, publish := range []bool{false, true} {
		cfg := &config.Archive{
			TimeZone:           "UTC",
			Channels:           []config.Channel{{Name: "#test"}, {Name: "It's private", Key: secret}},
			PublishChannelKeys: publish,
		}
		if got := strings.Contains(strings.ToLower(Views(cfg)), secret); got != publish {
			t.Errorf("publish %v: script contains the private key: %v", publish, got)
		}
		out, err := exec.Command(duckdb, "-no-agent", "-csv", "-noheader", "-c",
			configSQL(cfg)+"\nSELECT channel_hash, name, keys[1] FROM channels ORDER BY ALL;").CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %s", err, out)
		}
		private := "NULL"
		if publish {
			private = secret
		}
		want := "11,Public," + config.PublicChannelKey + "\n22,\"It's private\"," + private + "\nD9,#test," + test
		if got := strings.TrimSpace(string(out)); got != want {
			t.Errorf("publish %v: got\n%s\nwant\n%s", publish, got, want)
		}
	}
}
