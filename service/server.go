package service

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strconv"
	"strings"
	"time"

	"github.com/alireza0/s-ui/config"
	"github.com/alireza0/s-ui/core"
	"github.com/alireza0/s-ui/database"
	"github.com/alireza0/s-ui/logger"

	"github.com/sagernet/sing-box/common/tls"
	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/host"
	"github.com/shirou/gopsutil/v4/mem"
	"github.com/shirou/gopsutil/v4/net"
	"golang.zx2c4.com/wireguard/wgctrl/wgtypes"
)

type ServerService struct{}

func readRuntimeMem() (alloc uint64, sys uint64) {
	samples := [2]metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/total:bytes"},
	}
	metrics.Read(samples[:])
	if samples[0].Value.Kind() == metrics.KindUint64 {
		alloc = samples[0].Value.Uint64()
	}
	if samples[1].Value.Kind() == metrics.KindUint64 {
		sys = samples[1].Value.Uint64()
	}
	return alloc, sys
}

// singboxVersion is the sing-box module this binary was built with. The core is
// linked in rather than run as a separate binary, so it is fixed for the life
// of the process and read once here instead of on every status request.
var singboxVersion = func() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	for _, dep := range info.Deps {
		if dep.Path == "github.com/sagernet/sing-box" {
			if dep.Replace != nil {
				dep = dep.Replace
			}
			return strings.TrimPrefix(dep.Version, "v")
		}
	}
	return ""
}()

func (s *ServerService) GetStatus(request string) *map[string]interface{} {
	status := make(map[string]interface{}, 0)
	// The client chooses how long this list is and how often a name is in it.
	// Gather every figure at most once and iterate without allocating a slice.
	for req := range strings.SplitSeq(request, ",") {
		if _, done := status[req]; done {
			continue
		}
		switch req {
		case "cpu":
			status["cpu"] = s.GetCpuPercent()
		case "mem":
			status["mem"] = s.GetMemInfo()
		case "dsk":
			status["dsk"] = s.GetDiskInfo()
		case "dio":
			status["dio"] = s.GetDiskIO()
		case "swp":
			status["swp"] = s.GetSwapInfo()
		case "net":
			status["net"] = s.GetNetInfo()
		case "sys":
			status["sys"] = s.GetSystemInfo()
		case "sbd":
			status["sbd"] = s.GetSingboxInfo()
		case "db":
			status["db"] = s.GetDatabaseInfo()
		case "cal":
			status["cal"] = s.GetTrafficCalibration()
		}
	}
	return &status
}

func (s *ServerService) GetCpuPercent() float64 {
	percents, err := cpu.Percent(0, false)
	if err != nil || len(percents) == 0 {
		if err != nil {
			logger.Warning("get cpu percent failed:", err)
		}
		return 0
	}
	return percents[0]
}

func (s *ServerService) GetMemInfo() map[string]interface{} {
	info := make(map[string]interface{}, 0)
	memInfo, err := mem.VirtualMemory()
	if err != nil {
		logger.Warning("get virtual memory failed:", err)
	} else {
		info["current"] = memInfo.Used
		info["total"] = memInfo.Total
	}
	return info
}

func (s *ServerService) GetDiskInfo() map[string]interface{} {
	info := make(map[string]interface{}, 0)
	diskInfo, err := disk.Usage("/")
	if err != nil {
		logger.Warning("get disk usage failed:", err)
	} else {
		info["current"] = diskInfo.Used
		info["total"] = diskInfo.Total
	}
	return info
}

func (s *ServerService) GetDiskIO() map[string]interface{} {
	info := make(map[string]interface{}, 0)
	ioStats, err := disk.IOCounters()
	if err != nil {
		logger.Warning("get disk io counters failed:", err)
	} else if len(ioStats) > 0 {
		infoR, infoW := uint64(0), uint64(0)
		for _, ioStat := range ioStats {
			infoR += ioStat.ReadBytes
			infoW += ioStat.WriteBytes
		}
		info["read"] = infoR
		info["write"] = infoW
	} else {
		logger.Warning("can not find disk io counters")
	}
	return info
}

func (s *ServerService) GetSwapInfo() map[string]interface{} {
	info := make(map[string]interface{}, 0)
	swapInfo, err := mem.SwapMemory()
	if err != nil {
		logger.Warning("get swap memory failed:", err)
	} else {
		info["current"] = swapInfo.Used
		info["total"] = swapInfo.Total
	}
	return info
}

func (s *ServerService) GetNetInfo() map[string]interface{} {
	info := make(map[string]interface{}, 0)
	ioStats, err := net.IOCounters(false)
	if err != nil {
		logger.Warning("get io counters failed:", err)
	} else if len(ioStats) > 0 {
		ioStat := ioStats[0]
		info["sent"] = ioStat.BytesSent
		info["recv"] = ioStat.BytesRecv
		info["psent"] = ioStat.PacketsSent
		info["precv"] = ioStat.PacketsRecv
	} else {
		logger.Warning("can not find io counters")
	}
	return info
}

func (s *ServerService) GetSingboxInfo() map[string]interface{} {
	alloc, _ := readRuntimeMem()
	// One GetInstance, then a nil check. Reading IsRunning and dereferencing
	// GetInstance separately let a stop land in between, and this is the
	// endpoint the dashboard polls every few seconds.
	var box *core.Box
	if corePtr != nil {
		box = corePtr.GetInstance()
	}
	isRunning := box != nil
	uptime := uint32(0)
	if isRunning {
		uptime = box.Uptime()
	}
	return map[string]interface{}{
		"running": isRunning,
		"stats": map[string]interface{}{
			"NumGoroutine": uint32(runtime.NumGoroutine()),
			"Alloc":        alloc,
			"Uptime":       uptime,
		},
	}
}

func classifyInterfaceAddrs(netInterfaces []net.InterfaceStat) (ipv4 []string, ipv6 []string) {
	ipv4 = make([]string, 0)
	ipv6 = make([]string, 0)
	for i := 0; i < len(netInterfaces); i++ {
		if len(netInterfaces[i].Flags) > 2 && netInterfaces[i].Flags[0] == "up" && netInterfaces[i].Flags[1] != "loopback" {
			for _, address := range netInterfaces[i].Addrs {
				if strings.Contains(address.Addr, ".") {
					ipv4 = append(ipv4, address.Addr)
				} else if address.Addr != "" && !strings.HasPrefix(strings.ToLower(address.Addr), "fe80:") {
					ipv6 = append(ipv6, address.Addr)
				}
			}
		}
	}
	return ipv4, ipv6
}

func (s *ServerService) GetSystemInfo() map[string]interface{} {
	info := make(map[string]interface{}, 0)
	_, sys := readRuntimeMem()

	info["appMem"] = sys
	info["appThreads"] = uint32(runtime.NumGoroutine())
	cpuInfo, err := cpu.Info()
	if err == nil && len(cpuInfo) > 0 {
		info["cpuType"] = cpuInfo[0].ModelName
	}
	info["cpuCount"] = runtime.NumCPU()
	info["hostName"], _ = os.Hostname()
	info["appVersion"] = config.GetVersion()
	info["coreVersion"] = singboxVersion
	// get ip address
	netInterfaces, _ := net.Interfaces()
	ipv4, ipv6 := classifyInterfaceAddrs(netInterfaces)
	info["ipv4"] = ipv4
	info["ipv6"] = ipv6
	info["bootTime"], _ = host.BootTime()

	return info
}

func (s *ServerService) GetLogs(count string, level string) []string {
	c, err := strconv.Atoi(count)
	if err != nil {
		c = 10
	}
	return logger.GetLogs(c, level)
}

func (s *ServerService) GenKeypair(keyType string, options string) []string {
	if len(keyType) == 0 {
		return []string{"No keypair to generate"}
	}

	switch keyType {
	case "ech":
		return s.generateECHKeyPair(options)
	case "tls":
		return s.generateTLSKeyPair(options)
	case "tls-client":
		return s.generateTLSClientKeyPair(options)
	case "reality":
		return s.generateRealityKeyPair()
	case "wireguard":
		return s.generateWireGuardKey(options)
	case "openvpn":
		return s.generateOpenVPNStaticKey()
	}

	return []string{"Failed to generate keypair"}
}

func (s *ServerService) generateECHKeyPair(serverName string) []string {
	configPem, keyPem, err := tls.ECHKeygenDefault(serverName)
	if err != nil {
		return []string{"Failed to generate ECH keypair: ", err.Error()}
	}
	return append(strings.Split(configPem, "\n"), strings.Split(keyPem, "\n")...)
}

func (s *ServerService) generateTLSKeyPair(serverName string) []string {
	privateKeyPem, publicKeyPem, err := tls.GenerateCertificate(nil, nil, time.Now, serverName, time.Now().AddDate(0, 12, 0))
	if err != nil {
		return []string{"Failed to generate TLS keypair: ", err.Error()}
	}
	return append(strings.Split(string(privateKeyPem), "\n"), strings.Split(string(publicKeyPem), "\n")...)
}

func (s *ServerService) generateTLSClientKeyPair(commonName string) []string {
	fail := func(err error) []string {
		return []string{"Failed to generate TLS client keypair: ", err.Error()}
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return fail(err)
	}
	serialNumber, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return fail(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          serialNumber,
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.AddDate(0, 12, 0),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		Subject:               pkix.Name{CommonName: commonName},
	}
	certificateDer, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		return fail(err)
	}
	keyDer, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return fail(err)
	}
	keyPem := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDer})
	certificatePem := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificateDer})
	return append(strings.Split(string(keyPem), "\n"), strings.Split(string(certificatePem), "\n")...)
}

// generateOpenVPNStaticKey produces what `openvpn --genkey secret` writes: 256
// random bytes as hex between OpenVPN's own markers. tls-auth and tls-crypt
// take one of these rather than a PEM, and both ends of a tunnel have to carry
// the same one.
func (s *ServerService) generateOpenVPNStaticKey() []string {
	material := make([]byte, 256)
	if _, err := rand.Read(material); err != nil {
		return []string{"Failed to generate OpenVPN static key: ", err.Error()}
	}
	encoded := hex.EncodeToString(material)

	lines := []string{
		"#",
		"# 2048 bit OpenVPN static key",
		"#",
		"-----BEGIN OpenVPN Static key V1-----",
	}
	for offset := 0; offset < len(encoded); offset += 32 {
		lines = append(lines, encoded[offset:offset+32])
	}
	return append(lines, "-----END OpenVPN Static key V1-----")
}

func (s *ServerService) generateRealityKeyPair() []string {
	privateKey, err := wgtypes.GeneratePrivateKey()
	if err != nil {
		return []string{"Failed to generate Reality keypair: ", err.Error()}
	}
	publicKey := privateKey.PublicKey()
	return []string{"PrivateKey: " + base64.RawURLEncoding.EncodeToString(privateKey[:]), "PublicKey: " + base64.RawURLEncoding.EncodeToString(publicKey[:])}
}

func (s *ServerService) generateWireGuardKey(pk string) []string {
	if len(pk) > 0 {
		key, err := wgtypes.ParseKey(pk)
		if err != nil {
			return []string{"Failed to parse wireguard key: ", err.Error()}
		}
		return []string{key.PublicKey().String()}
	}
	wgKeys, err := wgtypes.GeneratePrivateKey()
	if err != nil {
		return []string{"Failed to generate wireguard keypair: ", err.Error()}
	}
	return []string{"PrivateKey: " + wgKeys.String(), "PublicKey: " + wgKeys.PublicKey().String()}
}

func (s *ServerService) GetDatabaseInfo() map[string]int64 {
	db := database.GetDB()
	if db == nil {
		return nil
	}

	var stats struct {
		Clients    int64
		Inbounds   int64
		Outbounds  int64
		Services   int64
		Endpoints  int64
		ClientUp   int64
		ClientDown int64
	}
	db.Raw(`SELECT
		COUNT(*) AS clients,
		COALESCE(SUM(up + total_up), 0) AS client_up,
		COALESCE(SUM(down + total_down), 0) AS client_down,
		(SELECT COUNT(*) FROM inbounds) AS inbounds,
		(SELECT COUNT(*) FROM outbounds) AS outbounds,
		(SELECT COUNT(*) FROM services) AS services,
		(SELECT COUNT(*) FROM endpoints) AS endpoints
	FROM clients`).Scan(&stats)

	return map[string]int64{
		"clients":    stats.Clients,
		"inbounds":   stats.Inbounds,
		"outbounds":  stats.Outbounds,
		"services":   stats.Services,
		"endpoints":  stats.Endpoints,
		"clientUp":   stats.ClientUp,
		"clientDown": stats.ClientDown,
	}
}
