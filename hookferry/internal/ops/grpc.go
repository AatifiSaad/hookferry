package ops

import (
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// DialLogs connects to the logs service. Traffic stays inside the cluster, so
// it is not encrypted here; a service mesh or TLS would add that.
//
// gRPC keeps one long-lived connection, which would send every call to a single
// replica. With round_robin and a dns:/// address it connects to all of them.
func DialLogs(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
	)
}
