package cli

import (
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type roomCmd struct {
	Bind     roomBindCmd     `cmd:"" help:"Bind an external gateway channel to a chat room or thread session."`
	Unbind   roomUnbindCmd   `cmd:"" help:"Remove a gateway channel binding from a chat room."`
	Bindings roomBindingsCmd `cmd:"" help:"List gateway channel bindings stored in the database."`
	Gateways roomGatewaysCmd `cmd:"" help:"List external gateways registered in the database."`
}

type roomBindCmd struct {
	Session       string `arg:"" help:"Room or thread session id."`
	Gateway       string `arg:"" help:"Gateway name (e.g. discord, slack, teams)."`
	Channel       string `arg:"" help:"External channel or thread id."`
	Label         string `help:"Optional human label (e.g. #ops)."`
	Direction     string `default:"bidirectional" help:"Message flow direction: bidirectional, inbound, or outbound."`
	NoRelayHumans bool   `help:"Do not relay human messages from other gateways or Desk to this channel."`
	JSON          bool   `name:"json" help:"Print the binding as JSON."`
}

func (c roomBindCmd) Run(g *Globals) error {
	relay := !c.NoRelayHumans
	p := rpc.RoomBindingPutParams{
		Session:     c.Session,
		Gateway:     c.Gateway,
		Channel:     c.Channel,
		Label:       c.Label,
		Direction:   c.Direction,
		RelayHumans: &relay,
	}
	return callOrPrint(g, rpc.MethodRoomBindingPut, p, c.JSON, func(b domain.RoomBinding) error {
		fmt.Printf("%s -> %s (%s, relay_humans=%t)\n", b.Key(), b.Session, b.EffectiveDirection(), b.RelaysHumans())
		return nil
	})
}

type roomUnbindCmd struct {
	Gateway string `arg:"" help:"Gateway name."`
	Channel string `arg:"" help:"External channel id."`
	Session string `help:"Optional session id guard; refuses if bound to another session."`
}

func (c roomUnbindCmd) Run(g *Globals) error {
	var res rpc.DeleteResult
	if err := g.call(rpc.MethodRoomBindingDelete, rpc.RoomBindingDeleteParams(c), &res); err != nil {
		return err
	}
	if res.Removed {
		fmt.Printf("unbound %s:%s\n", c.Gateway, c.Channel)
	} else {
		fmt.Printf("no binding for %s:%s\n", c.Gateway, c.Channel)
	}
	return nil
}

type roomBindingsCmd struct {
	Session string `help:"Filter by room/thread session id."`
	Gateway string `help:"Filter by gateway name."`
	Channel string `help:"Filter by external channel id."`
	JSON    bool   `name:"json" help:"Print bindings as JSON."`
}

func (c roomBindingsCmd) Run(g *Globals) error {
	p := rpc.RoomBindingListParams{Session: c.Session, Gateway: c.Gateway, Channel: c.Channel}
	return callOrPrint(g, rpc.MethodRoomBindingList, p, c.JSON, func(list []domain.RoomBinding) error {
		for _, b := range list {
			label := b.Label
			if label != "" {
				label = " (" + label + ")"
			}
			fmt.Printf("%s%s -> %s  dir=%s relay_humans=%t source=%s\n",
				b.Key(), label, b.Session, b.EffectiveDirection(), b.RelaysHumans(), b.Source)
		}
		return nil
	})
}

type roomGatewaysCmd struct {
	Kind string `help:"Filter by gateway kind (e.g. discord, slack)."`
	JSON bool   `name:"json" help:"Print gateways as JSON."`
}

func (c roomGatewaysCmd) Run(g *Globals) error {
	return callOrPrint(g, rpc.MethodGatewayList, rpc.GatewayListParams{Kind: c.Kind}, c.JSON, func(list []domain.GatewayRecord) error {
		for _, gw := range list {
			fmt.Printf("%s  kind=%s enabled=%t status=%s\n", gw.Name, gw.Kind, gw.Enabled, gw.Status)
		}
		return nil
	})
}
