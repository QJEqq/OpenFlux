package mobile

import (
	"errors"
	"fmt"

	"github.com/p1neappleXpress/OpenFlux/socks5"
	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/tunnel"
	"github.com/p1neappleXpress/OpenFlux/utils"
	"github.com/p1neappleXpress/OpenFlux/share" 
)
func StartSocksLink(link, socksAddr string) string {
	c, err := share.Decode(link)
	if err != nil {
		return err.Error()
	}
	return StartSocks(sessionSpecsOf(c), c.Secret, socksAddr)
}
func StartSocks(specsJSON, encryptionSecret, socksAddr string) string {
	if socksAddr == "" {
		socksAddr = "127.0.0.1:1080"
	}
	return startSocks(socksAddr, "", "", func() (transport.Transport, error) {
		return buildSession(specsJSON, encryptionSecret, false) // как StartSession, mobile.go:91
	})
}

// StartSocksLinkAuth is StartSocksLink with a listener that demands RFC 1929 username/password
// authentication.
//
// Loopback is not private on a phone: every application can connect to 127.0.0.1, including the
// ones the user kept out of the VPN. An open SOCKS5 there lets any of them send its own requests
// through the channel and read the address the exit shows the world — exactly what VPN detectors
// such as RKNHardering look for. The app passes credentials only it and its own Xray outbound know.
func StartSocksLinkAuth(link, socksAddr, username, password string) string {
	if username == "" || password == "" {
		return "socks credentials are empty"
	}
	c, err := share.Decode(link)
	if err != nil {
		return err.Error()
	}
	if socksAddr == "" {
		socksAddr = "127.0.0.1:1080"
	}
	return startSocks(socksAddr, username, password, func() (transport.Transport, error) {
		return buildSession(sessionSpecsOf(c), c.Secret, false)
	})
}

// A start gives up as soon as CancelStart or Stop is called, whatever it is
// waiting for; see start.go.
func startSocks(socksAddr, username, password string, build func() (transport.Transport, error)) string {
	start := client.beginStart()
	if start == nil {
		return ""
	}
	client.startMu.Lock()
	defer client.startMu.Unlock()
	if start.isCancelled() {
		return errStartCancelled.Error() // nothing has been set up yet, nothing to clear
	}
	clearRoute() // why the last start failed is not why this one does

	utils.SetLevel(int(debugLevel.Load()))
	utils.SetLogSink(appendLog)

	fail := func(err error) string {
		if !errors.Is(err, errStartCancelled) {
			appendLog(fmt.Sprintf("[ERROR] Ошибка запуска: %v", err))
		}
		client.failStart(start)
		detachPrompt() // 0.17 переименовал captcha → prompt (коммит 1fd2f23)
		setAuthProxy(nil)
		return err.Error()
	}

	trans, err := build()
	if err != nil {
		return fail(err)
	}

	tun := tunnel.NewTCPTunnel(trans, false)
	// From here on a start that fails takes down what it has built: the tunnel's
	// network stack and the carriers, which would otherwise live on unseen.
	drop := func(err error) string {
		tun.Close()
		abandon(trans)
		return fail(err)
	}
	if e := tun.Err(); e != nil {
		return drop(e)
	}

	if err := start.run(trans); err != nil {
		return drop(err)
	}

	srv := socks5.NewSOCKS5Server(socksAddr, tun)
	// Before Bind: from the first accepted connection on, a client that does not offer
	// username/password is refused. Empty keeps the open listener StartSocks callers had.
	srv.SetAuth(username, password)
	if err := srv.Bind(); err != nil { // синхронно ловим "address in use"
		return drop(err)
	}

	if !client.finishStart(start, func() {
		client.transport = trans
		client.tun = tun
		client.socks = srv
	}) {
		_ = srv.Close()
		return drop(errStartCancelled)
	}

	appendLog(fmt.Sprintf("[ANDROID] SOCKS5 на %s (openflux как нода)", socksAddr))
	utils.SafeGo("mobile.socks", func() { _ = srv.Start() }) // блокируется; Close() разблокирует
	return ""

}
