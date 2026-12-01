package tracker

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"minitorrent/internal/manifest"
)

// FetchManifest pede ao tracker o manifesto que a semente publicou
// (GET /manifest). Com infohash vazio, recebe o único manifesto publicado.
func FetchManifest(ctx context.Context, baseURL, infohash string) (*manifest.Manifest, error) {
	u := strings.TrimRight(baseURL, "/") + "/manifest"
	if infohash != "" {
		u += "?infohash=" + url.QueryEscape(infohash)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("%s", bytes.TrimSpace(msg))
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxManifestBytes))
	if err != nil {
		return nil, err
	}
	m, err := manifest.Parse(data)
	if err != nil {
		return nil, fmt.Errorf("manifesto recebido inválido: %w", err)
	}
	if infohash != "" {
		ih := m.InfoHash()
		if got := hex.EncodeToString(ih[:]); got != infohash {
			return nil, fmt.Errorf("o tracker devolveu o manifesto %s, e não %s", got, infohash)
		}
	}
	return m, nil
}
