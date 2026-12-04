import grpc from "k6/net/grpc";
import exec from "k6/execution";
import { Rate } from "k6/metrics";

const TARGET = __ENV.TARGET || "localhost:30051";
const SUMMARY_PATH = __ENV.SUMMARY_PATH || "summary.json";
const BASE_RPS = Number(__ENV.BASE_RPS || 200);
const PEAK_RPS = Number(__ENV.PEAK_RPS || 2000);
const MAX_VUS = Number(__ENV.MAX_VUS || 200);
const POLLS = Number(__ENV.POLLS || 200);
const PHASE_SECONDS = Number(__ENV.PHASE_SECONDS || 15);
const HOT_SHARE = 0.3;
const VOTE_SHARE = 0.1;
const RESULTS_SHARE = 0.45;
const OPTIONS = ["Java", "Python", "Go", "Kotlin"];
const STAGES = [
  { target: BASE_RPS, duration: "1m" },
  { target: PEAK_RPS, duration: "3m" },
  { target: PEAK_RPS, duration: "2m" },
  { target: BASE_RPS, duration: "1m" },
  { target: BASE_RPS, duration: "2m" },
];
const TOTAL_SECONDS = 9 * 60;
const PHASES = Math.ceil(TOTAL_SECONDS / PHASE_SECONDS) + 2;

const client = new grpc.Client();
client.load(["../../proto"], "polls/v1/polls.proto");

const ok = new Rate("ok");

function phaseThresholds() {
  const thresholds = {};
  for (let phase = 0; phase < PHASES; phase++) {
    const tag = String(phase).padStart(3, "0");
    thresholds[`grpc_req_duration{phase:${tag}}`] = ["max>=0"];
    thresholds[`ok{phase:${tag}}`] = ["rate>=0"];
  }
  for (const method of ["CastVote", "GetResults", "GetPoll"]) {
    thresholds[`grpc_req_duration{method:${method}}`] = ["max>=0"];
    thresholds[`ok{method:${method}}`] = ["rate>=0"];
  }
  return thresholds;
}

export const options = {
  scenarios: {
    ramp: {
      executor: "ramping-arrival-rate",
      startRate: BASE_RPS,
      timeUnit: "1s",
      preAllocatedVUs: 50,
      maxVUs: MAX_VUS,
      stages: STAGES,
    },
  },
  setupTimeout: "180s",
  summaryTrendStats: ["p(50)", "p(95)", "p(99)", "max", "count"],
  thresholds: phaseThresholds(),
};

export function setup() {
  client.connect(TARGET, { plaintext: true, timeout: "10s" });
  const pollIds = [];
  const endsAt = Date.now() + 24 * 60 * 60 * 1000;
  for (let index = 0; index < POLLS; index++) {
    const request = {
      idempotency_key: `k6-${endsAt}-${index}`,
      owner_id: 7,
      question: "Which language should we learn next?",
      options: OPTIONS,
      ends_at_epoch_ms: endsAt,
    };
    const response = client.invoke("polls.v1.PollService/CreatePoll", request, { timeout: "5s" });
    pollIds.push(response.message.pollId);
  }
  client.close();
  return { pollIds, startedAt: Date.now() };
}

export function handleSummary(data) {
  const summary = { metrics: data.metrics, setup: data.setup_data, state: data.state };
  return { [SUMMARY_PATH]: JSON.stringify(summary) };
}

let connected = false;

function pickPoll(pollIds) {
  if (Math.random() < HOT_SHARE) {
    return pollIds[0];
  }
  const index = Math.floor(Math.random() * pollIds.length);
  return pollIds[index];
}

function pickCall(pollId, iteration) {
  const draw = Math.random();
  if (draw < VOTE_SHARE) {
    const request = { poll_id: pollId, user_id: 10000000 + iteration, option_id: 1 + (iteration % OPTIONS.length) };
    return ["CastVote", request];
  }
  if (draw < VOTE_SHARE + RESULTS_SHARE) {
    return ["GetResults", { poll_id: pollId }];
  }
  return ["GetPoll", { poll_id: pollId, user_id: 1 + (iteration % 1000000) }];
}

export default function (data) {
  if (!connected) {
    client.connect(TARGET, { plaintext: true, timeout: "5s" });
    connected = true;
  }
  const elapsedSeconds = (Date.now() - exec.scenario.startTime) / 1000;
  const phase = String(Math.floor(elapsedSeconds / PHASE_SECONDS)).padStart(3, "0");
  const iteration = exec.scenario.iterationInTest;
  const pollId = pickPoll(data.pollIds);
  const [method, request] = pickCall(pollId, iteration);
  const tags = { method, phase };
  const response = client.invoke(`polls.v1.PollService/${method}`, request, { timeout: "1s", tags });
  const succeeded = response.status === grpc.StatusOK;
  ok.add(succeeded, tags);
  if (response.status === grpc.StatusUnavailable) {
    client.close();
    connected = false;
  }
}
