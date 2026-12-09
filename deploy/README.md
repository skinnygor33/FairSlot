# FairSlot Cluster Deployment Guide

## 1. Local 4-Node Cluster & Demo 5
- Start: ./deploy/run-cluster.sh start
- Failover test: ./deploy/run-cluster.sh demo5
- Stop: ./deploy/run-cluster.sh stop

## 2. Multi-VM Deployment (4 Hosts)
Open TCP ports 4369 (EPMD), 9100-9110 (Erlang dist), and 8080 (Web).
Set FAIRSLOT_BACKEND=jinterface, FAIRSLOT_ERLANG_NODES='fairslot_a@host1,fairslot_b@host2,fairslot_c@host3', and identical FAIRSLOT_COOKIE on all 4 hosts.
