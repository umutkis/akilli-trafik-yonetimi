import traci


def junction_metrics(tls_id):
    lanes = sorted(set(traci.trafficlight.getControlledLanes(tls_id)))
    vehicle_count = 0
    halting = 0
    wait_sum = 0.0
    speed_sum = 0.0
    occ_sum = 0.0
    lane_list = []
    for lane in lanes:
        n = traci.lane.getLastStepVehicleNumber(lane)
        queue = traci.lane.getLastStepHaltingNumber(lane)
        vehicle_count += n
        halting += queue
        lane_list.append({"lane_id": lane, "vehicle_count": n, "queue_len": queue})
        wait_sum += traci.lane.getWaitingTime(lane)
        speed_sum += traci.lane.getLastStepMeanSpeed(lane) * n
        occ_sum += traci.lane.getLastStepOccupancy(lane)
    return {
        "vehicle_count": vehicle_count,
        "queue_len": halting,
        "waiting_time_s": round(wait_sum, 2),
        "mean_speed_ms": round(speed_sum / vehicle_count, 2) if vehicle_count else 0.0,
        "occupancy_pct": round(occ_sum / len(lanes), 2) if lanes else 0.0,
        "phase": traci.trafficlight.getPhase(tls_id),
        "program": traci.trafficlight.getProgram(tls_id),
        "lanes": lane_list,
    }