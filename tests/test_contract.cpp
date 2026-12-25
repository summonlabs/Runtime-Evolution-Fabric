// Runtime Evolution Fabric - contract tests: authority, ledger, negotiation and
// recovery rules that only show in the interplay of several commands.

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "support/fabric_harness.hpp"
#include "support/fixtures.hpp"
#include "support/test_framework.hpp"

using namespace ref;
using reftest::Fabric;
using reftest::TempDir;
using reftest::TestWorker;
using reftest::bootstrap_fleet;

namespace {

RuntimeComponentId orders() { return RuntimeComponentId::from_valid("orders"); }
EvolutionPlanId plan_id(const char* id = "plan-1") { return EvolutionPlanId::from_valid(id); }
RuntimeGeneration generation(std::uint64_t raw) { return RuntimeGeneration::from_raw(raw); }
FieldId field(const char* name) { return FieldId::from_valid(name); }

// Waits for something another thread does, however long that takes: what never
// happens is a test that hangs, not one that failed because the machine was busy.
void wait_until(const std::function<bool()>& condition) {
  while (!condition()) std::this_thread::sleep_for(std::chrono::milliseconds(10));
}

ProtocolHandshake handshake_of(const char* component, std::uint64_t runtime_generation, const char* worker,
                               std::uint64_t boot, const char* protocols, const char* schemas,
                               const std::string& artifact) {
  ProtocolHandshake handshake;
  handshake.component = RuntimeComponentId::from_valid(component);
  handshake.version.number = VersionNumber{static_cast<std::uint16_t>(runtime_generation), 0, 0};
  handshake.version.artifact.build = BuildId::from_valid(artifact);
  handshake.runtime_generation = generation(runtime_generation);
  handshake.worker = WorkerId::from_valid(worker);
  handshake.boot = WorkerBootId::from_raw(boot);
  handshake.protocol = ProtocolId::from_valid("ref-wire");
  (void)decode_generation_set(protocols, handshake.supported_protocols);
  handshake.required_minimum = handshake.supported_protocols.lowest();
  (void)decode_generation_set(schemas, handshake.supported_schemas);
  handshake.committed_schema = handshake.supported_schemas.lowest();
  handshake.capability_generation = CapabilityGeneration::from_raw(1);
  return handshake;
}

std::unique_ptr<EvolutionClient> client_of(std::uint16_t port, bool operator_mode = false) {
  ClientConfig config;
  config.port = port;
  config.operator_mode = operator_mode;
  return std::make_unique<EvolutionClient>(config);
}

std::unique_ptr<EvolutionClient> operator_client(Fabric& fabric) {
  auto client = client_of(fabric.port(), true);
  HandshakeOutcome outcome;
  REF_CHECK_STATUS_OK(client->connect(
      handshake_of("operator-console", 1, "operator-console", 1, "1,2", "1,2,3", "operator-console"), outcome));
  return client;
}

// Sends a request and returns the status text of the answer.
std::string ask(EvolutionClient& client, MessageType type, const WireMessage& payload) {
  Frame response;
  WireMessage body;
  const Status sent = client.request(type, payload, response, body);
  if (sent.is_failure()) return "TRANSPORT " + sent.to_string();
  const auto status = body.text(field("status"));
  return status.has_value() ? std::string(*status) : std::string("NO_STATUS");
}

std::string query_status(EvolutionClient& client) {
  WireMessage query;
  (void)query.set_text(field("query"), "epochs");
  return ask(client, MessageType::QueryState, query);
}

std::string report_state(EvolutionClient& client, std::uint64_t state_generation) {
  WireMessage report;
  (void)report.set_document(field("json"), "{}");
  (void)report.set_u64(field("state_generation"), state_generation);
  return ask(client, MessageType::ReconcileReport, report);
}

bool find_live(Fabric& fabric, const char* worker, LiveWorker& out) {
  for (const LiveWorker& entry : fabric->live_workers()) {
    if (entry.worker == WorkerId::from_valid(worker)) {
      out = entry;
      return true;
    }
  }
  return false;
}

LifecycleState lifecycle_of(Fabric& fabric, std::uint64_t raw) {
  const DurableState state = fabric->durable_state_copy();
  const RuntimeComponentVersion* version = state.components.find(orders(), generation(raw));
  return version == nullptr ? LifecycleState::Failed : version->lifecycle;
}

void advance_to(Fabric& fabric, std::initializer_list<RolloutStage> stages) {
  for (const RolloutStage stage : stages) REF_CHECK_STATUS_OK(fabric.advance(stage).status);
}

PlanSpec spec_for(const char* id, std::uint64_t candidate) {
  PlanSpec spec;
  spec.id = plan_id(id);
  spec.component = orders();
  spec.candidate_generation = generation(candidate);
  spec.canary_cohort = CohortId::from_valid("canary-a");
  spec.cohorts.push_back(spec.canary_cohort);
  return spec;
}

void bind_migration(PlanSpec& spec, std::uint64_t source, std::uint64_t target) {
  spec.migration = MigrationId::from_valid("migration-" + std::to_string(source) + "-" + std::to_string(target));
  spec.migration_generation = MigrationGeneration::first();
  spec.migration_source = SchemaGeneration::from_raw(source);
  spec.migration_target = SchemaGeneration::from_raw(target);
}

// Generations 1 and 2 registered the way workers declare themselves on the wire:
// by build label, without a content hash.
RuntimeComponentVersion declared(std::uint64_t raw, LifecycleState lifecycle) {
  RuntimeComponentVersion version = reftest::make_component(
      "orders", raw, raw == 1 ? "1" : "1,2", raw == 1 ? "1" : "1,2", lifecycle,
      raw == 1 ? std::vector<std::pair<std::uint64_t, std::uint64_t>>{}
               : std::vector<std::pair<std::uint64_t, std::uint64_t>>{{1, 2}, {2, 1}, {2, 3}},
      {}, raw == 1 ? "refworker-gen1" : "refworker-gen2");
  version.version.artifact.content_hash = IntegrityDigest{};
  return version;
}

void bootstrap_declared_fleet(Fabric& fabric) {
  REF_CHECK_STATUS_OK(fabric.register_component(declared(1, LifecycleState::Current)).status);
  REF_CHECK_STATUS_OK(fabric.register_component(declared(2, LifecycleState::Registered)).status);
  REF_CHECK_STATUS_OK(fabric.publish_edge(1, 2).status);
}

WorkerConfig worker_config(Fabric& fabric, std::uint64_t raw, const char* worker, const std::string& state_path) {
  const RuntimeComponentVersion version = declared(raw, LifecycleState::Registered);
  WorkerConfig config;
  config.port = fabric.port();
  config.component = orders();
  config.version = version.version;
  config.generation = generation(raw);
  config.worker = WorkerId::from_valid(worker);
  config.boot = WorkerBootId::from_raw(1);
  config.protocol = ProtocolId::from_valid("ref-wire");
  config.supported_protocols = version.protocols.supported;
  config.supported_schemas = version.schemas.supported;
  config.migrations = version.migrations;
  config.capability_generation = version.capability_generation;
  config.state_path = state_path;
  return config;
}

// A runtime worker that serves its session on a thread of its own.
class ServingWorker {
 public:
  explicit ServingWorker(const WorkerConfig& config) : worker_(config) {
    REF_CHECK_STATUS_OK(worker_.initialize_state(config.worker.view(), 0));
    HandshakeOutcome outcome;
    const Status registered = worker_.connect_and_register(outcome);
    REF_CHECK_STATUS_OK(registered);
    if (registered.is_ok()) thread_ = std::thread([this] { (void)worker_.serve(); });
  }
  // The coordinator is stopped first: that ends the session.
  void join(Fabric& fabric) {
    fabric->stop();
    if (thread_.joinable()) thread_.join();
  }
  [[nodiscard]] std::uint64_t schema() const { return worker_.observed_schema().raw(); }

 private:
  RuntimeWorker worker_;
  std::thread thread_{};
};

void drain_old_worker(Fabric& fabric, TestWorker& old_worker) {
  REF_CHECK_STATUS_OK(fabric->command_request_drain(fabric.op(), orders(), generation(1)).status);
  REF_CHECK_STATUS_OK(old_worker.complete(plan_id(), RolloutStageId::from_valid("drain"),
                                          fabric.plan().stage_generation, MigrationOutcome::NotRequired, true));
}

}  // namespace

// ---------------------------------------------------------------------------
// Values and the durable image
// ---------------------------------------------------------------------------
REF_TEST(contract, a_number_above_the_counter_is_refused) {
  bool ok = false;
  REF_CHECK_EQ(parse_u64("18446744073709551614", ok), kGenerationCeiling);
  REF_CHECK(ok);
  for (const char* text : {"18446744073709551615", "18446744073709551616", "18446744073709551619"}) {
    REF_CHECK_EQ(parse_u64(text, ok), 0ull);
    REF_CHECK_MSG(!ok, text);
  }
  std::uint64_t sum = 0;
  REF_CHECK(!checked_add(5, 0xFFFFFFFFFFFFFFFFull, sum));
}

REF_TEST(contract, long_notes_survive_the_durable_image) {
  DurableState state;
  RuntimeComponentVersion version = reftest::make_component("orders", 1, "1", "1", LifecycleState::Current);
  version.notes = DetailText::from_valid(std::string(150, 'n'));
  REF_CHECK_STATUS_OK(state.components.publish(version));
  std::string bytes;
  REF_CHECK_STATUS_OK(DurableStore::encode(state, bytes));
  DurableState loaded;
  REF_CHECK_STATUS_OK(DurableStore::decode(bytes, loaded));
  const RuntimeComponentVersion* stored = loaded.components.find(orders(), generation(1));
  REF_CHECK(stored != nullptr && stored->notes == version.notes);
}

REF_TEST(contract, what_the_image_cannot_hold_is_refused_before_it_is_written) {
  TempDir dir("contract-unreadable");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  RuntimeComponentVersion crowded = reftest::make_component("billing", 1, "1", "1", LifecycleState::Current);
  for (std::size_t i = 0; i <= limits::kFeatureGates; ++i) {
    crowded.features.push_back(reftest::feature(("feature-" + std::to_string(i)).c_str(), 1, true, true));
  }
  REF_CHECK(fabric.register_component(crowded).status.is_failure());
  RuntimeComponentVersion half_set = reftest::make_component("billing", 2, "1", "1", LifecycleState::Current);
  half_set.compatible_generations.max = generation(4);
  REF_CHECK(fabric.register_component(half_set).status.is_failure());
  PlanSpec spec = spec_for("plan-1", 2);
  spec.required_evidence.resize(limits::kExplanationLines + 1);
  REF_CHECK(fabric->command_create_plan(fabric.op(), spec).status.is_failure());
  fabric.restart();  // whatever was accepted can be read back
  REF_CHECK_EQ(fabric->durable_state_copy().components.version_count(), 2u);
}

// ---------------------------------------------------------------------------
// Compatibility decisions
// ---------------------------------------------------------------------------
REF_TEST(contract, negotiation_takes_the_highest_common_generation) {
  const ProtocolRegistry registry = reftest::make_protocol_registry();
  NegotiationRequest request;
  request.protocol = ProtocolId::from_valid("ref-wire");
  (void)decode_generation_set("1,2", request.local_supported);
  (void)decode_generation_set("1,2", request.peer_supported);
  const NegotiationResult both = ProtocolNegotiator(&registry).negotiate(request);
  REF_CHECK_EQ(both.chosen.raw(), 2ull);
  REF_CHECK(!both.downgraded);
  REF_CHECK_EQ(both.operation_class, OperationClass::FullMutation);
  // Generation 1 is all these two share, so it is no downgrade.
  request.local_supported = ProtocolGenerationSet{};
  request.peer_supported = ProtocolGenerationSet{};
  (void)decode_generation_set("1,2", request.local_supported);
  (void)decode_generation_set("1,7", request.peer_supported);
  const NegotiationResult only_one = ProtocolNegotiator(&registry).negotiate(request);
  REF_CHECK_EQ(only_one.chosen.raw(), 1ull);
  REF_CHECK(!only_one.downgraded);
}

REF_TEST(contract, a_wide_format_range_is_not_walked) {
  SchemaRegistry registry = reftest::make_schema_registry();
  SchemaDescriptor wide =
      *registry.find(SchemaId::from_valid("component-state"), SchemaGeneration::from_raw(3));
  wide.generation = SchemaGeneration::from_raw(1000000000000ull);
  wide.writable_formats =
      SchemaGenerationRange::closed(SchemaGeneration::from_raw(2), SchemaGeneration::from_raw(kGenerationCeiling));
  wide.readable_formats = wide.writable_formats;
  REF_CHECK_STATUS_OK(registry.publish(wide));
  REF_CHECK_OUTCOME(registry.write_compatibility(wide.id, wide.generation, SchemaGeneration::from_raw(1)).outcome,
                    CompatOutcome::IncompatibleSchema);
}

REF_TEST(contract, a_conditional_rollback_still_needs_a_live_target) {
  ComponentRegistry components;
  REF_CHECK_STATUS_OK(components.publish(reftest::make_component("orders", 1, "1", "1", LifecycleState::Current)));
  CompatibilityMatrix matrix;
  CompatibilityEdge edge = reftest::make_edge(2, 1, "compatible");
  edge.aspect(CompatAspect::WireProtocol).outcome = CompatOutcome::CompatibleAfterProtocolNegotiation;
  edge.permissions = derive_permissions(edge);
  edge.requires_protocol_downgrade = true;
  edge.downgrade_to = ProtocolGeneration::from_raw(1);
  REF_CHECK_STATUS_OK(matrix.upsert(edge));
  RollbackRequest request;
  request.id = RollbackId::from_valid("rollback-1");
  request.generation = RollbackGeneration::first();
  request.component = orders();
  request.current_generation = generation(2);
  request.target_generation = generation(1);
  request.current_protocol = ProtocolGeneration::from_raw(2);
  request.target_protocol = ProtocolGeneration::from_raw(1);
  request.epoch = EvolutionEpoch::first();
  request.coordinator_epoch = CoordinatorEpoch::first();
  request.evidence_current = true;
  const SchemaRegistry schemas = reftest::make_schema_registry();
  REF_CHECK(!evaluate_rollback(request, matrix, components, schemas).is_allowed());
  request.target_process_available = true;
  REF_CHECK_OUTCOME(evaluate_rollback(request, matrix, components, schemas).outcome,
                    RollbackOutcome::RequiresProtocolDowngrade);
}

REF_TEST(contract, a_reverse_migration_is_applied_once) {
  TempDir dir("contract-reverse");
  const std::string path = dir.file("worker.state");
  REF_CHECK_STATUS_OK(reftest::make_worker_state(path, "orders", 1));
  const SchemaRegistry schemas = reftest::make_schema_registry();
  const StateMigrator migrator(&schemas);
  MigrationContract contract;
  contract.id = MigrationId::from_valid("migration-1-2");
  contract.generation = MigrationGeneration::first();
  contract.schema = SchemaId::from_valid("component-state");
  contract.source = SchemaGeneration::from_raw(1);
  contract.target = SchemaGeneration::from_raw(2);
  contract.runtime_generation = generation(2);
  contract.epoch = EvolutionEpoch::first();
  REF_CHECK_STATUS_OK(migrator.migrate(path, contract).status);
  REF_CHECK_STATUS_OK(migrator.reverse(path, contract).status);
  // The runtime goes on working on the restored state; a repeated request must
  // not put the checkpoint over it.
  REF_CHECK_STATUS_OK(reftest::make_worker_state(path, "orders", 7));
  REF_CHECK_STATUS_OK(migrator.reverse(path, contract).status);
  StateFile file;
  REF_CHECK_STATUS_OK(read_state_file(path, file));
  StateObject object;
  REF_CHECK_STATUS_OK(StateObject::decode(file.payload, object));
  const StateValue* counter = object.find(field("mutation_counter"));
  REF_CHECK(counter != nullptr && counter->number == 7ull);
}

// ---------------------------------------------------------------------------
// Who may write
// ---------------------------------------------------------------------------
REF_TEST(contract, a_draining_generation_is_no_writer_and_the_new_writer_waits_for_it) {
  TempDir dir("contract-drain");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  REF_CHECK_STATUS_OK(fabric.create_plan("orders", 2, "canary-a", nullptr, false).status);
  advance_to(fabric, {RolloutStage::CompatibilityProven, RolloutStage::CanaryCohort, RolloutStage::MixedVersionCohort});
  TestWorker old_worker(fabric, "worker-a", 1, 1, "1", "1");
  REF_CHECK_STATUS_OK(old_worker.connect());
  TestWorker candidate(fabric, "worker-b", 1, 2, "1,2", "1,2");
  REF_CHECK_STATUS_OK(candidate.connect());
  REF_CHECK(fabric->authority(orders()).may_write(generation(1)));
  REF_CHECK_STATUS_OK(fabric->command_request_drain(fabric.op(), orders(), generation(1)).status);
  REF_CHECK(!fabric->authority(orders()).may_write(generation(1)));
  // The old worker was asked, but has not reported that it is done.
  REF_CHECK_STATUS_CODE(fabric.advance(RolloutStage::NewWriterEnabled).status, ErrorCode::Unauthorized);
  REF_CHECK_STATUS_OK(old_worker.complete(plan_id(), RolloutStageId::from_valid("drain"),
                                          fabric.plan().stage_generation, MigrationOutcome::NotRequired, true));
  REF_CHECK_STATUS_OK(fabric.advance(RolloutStage::NewWriterEnabled).status);
}

REF_TEST(contract, a_heartbeat_does_not_undo_a_completed_drain) {
  TempDir dir("contract-heartbeat");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  REF_CHECK_STATUS_OK(fabric.create_plan("orders", 2, "canary-a", nullptr, false).status);
  TestWorker old_worker(fabric, "worker-a", 1, 1, "1", "1");
  REF_CHECK_STATUS_OK(old_worker.connect());
  drain_old_worker(fabric, old_worker);
  WireMessage heartbeat;
  (void)heartbeat.set_text(field("worker"), "worker-a");
  (void)heartbeat.set_u64(field("boot"), 1);
  REF_CHECK_EQ(ask(old_worker.client(), MessageType::Heartbeat, heartbeat), std::string("OK"));
  LiveWorker live;
  REF_CHECK(find_live(fabric, "worker-a", live) && !live.active);
}

REF_TEST(contract, only_one_of_two_current_generations_writes) {
  TempDir dir("contract-two-current");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  REF_CHECK_STATUS_OK(
      fabric.register_component(reftest::make_component("orders", 3, "1", "1", LifecycleState::Current)).status);
  const AuthorityView view = fabric->authority(orders());
  REF_CHECK_EQ(view.authoritative.raw(), 3ull);
  REF_CHECK(view.may_write(generation(3)));
  REF_CHECK(!view.may_write(generation(1)));
}

REF_TEST(contract, an_operator_session_keeps_its_authority_after_a_refused_command) {
  TempDir dir("contract-operator");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  REF_CHECK_STATUS_OK(fabric.create_plan("orders", 2, "canary-a", nullptr, false).status);
  const auto client = operator_client(fabric);
  WireMessage unknown;
  (void)unknown.set_text(field("plan"), "no-such-plan");
  REF_CHECK_EQ(ask(*client, MessageType::RequestPlanRebind, unknown), std::string("NOT_FOUND"));
  WireMessage known;
  (void)known.set_text(field("plan"), "plan-1");
  REF_CHECK_EQ(ask(*client, MessageType::RequestPlanRebind, known), std::string("OK"));
}

REF_TEST(contract, a_process_with_another_artifact_is_not_the_registered_generation) {
  TempDir dir("contract-artifact");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  HandshakeOutcome outcome;
  const auto impostor = client_of(fabric.port());
  REF_CHECK_STATUS_CODE(
      impostor->connect(handshake_of("orders", 1, "worker-x", 1, "1", "1", "refworker-patched"), outcome),
      ErrorCode::Conflict);
  const auto genuine = client_of(fabric.port());
  REF_CHECK_STATUS_OK(genuine->connect(handshake_of("orders", 1, "worker-y", 1, "1", "1", "refworker-gen1"), outcome));
}

REF_TEST(contract, one_boot_identity_runs_one_generation) {
  TempDir dir("contract-boot");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  TestWorker first(fabric, "worker-a", 5, 1, "1", "1");
  REF_CHECK_STATUS_OK(first.connect());
  TestWorker other(fabric, "worker-a", 5, 2, "1,2", "1,2");
  REF_CHECK_STATUS_CODE(other.connect(), ErrorCode::StaleBoot);
  TestWorker upgraded(fabric, "worker-a", 6, 2, "1,2", "1,2");
  REF_CHECK_STATUS_OK(upgraded.connect());
}

REF_TEST(contract, a_session_cannot_turn_into_another_worker) {
  TempDir dir("contract-session");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  TestWorker worker(fabric, "worker-a", 1, 1, "1", "1");
  REF_CHECK_STATUS_OK(worker.connect());
  WireMessage hello;
  (void)hello.set_text(field("component"), "orders");
  (void)hello.set_text(field("version"), "1.0.0");
  (void)hello.set_text(field("artifact"), "refworker-gen1");
  (void)hello.set_u64(field("runtime_generation"), 1);
  (void)hello.set_text(field("worker"), "worker-z");
  (void)hello.set_u64(field("boot"), 1);
  (void)hello.set_text(field("protocol"), "ref-wire");
  (void)hello.set_text(field("supported_protocols"), "1");
  (void)hello.set_text(field("supported_schemas"), "1");
  (void)hello.set_u64(field("capability_generation"), 1);
  REF_CHECK_EQ(ask(worker.client(), MessageType::Hello, hello), std::string("CONFLICT"));
  LiveWorker live;
  REF_CHECK(!find_live(fabric, "worker-z", live));
  REF_CHECK(find_live(fabric, "worker-a", live));
}

REF_TEST(contract, the_declared_safety_floor_holds_at_the_handshake) {
  TempDir dir("contract-floor");
  Fabric fabric(dir.file("evolution.state"));
  RuntimeComponentVersion version = reftest::make_component("orders", 1, "1,2", "1", LifecycleState::Current, {}, {},
                                                            "refworker-gen1");
  version.protocols.minimum_safety = ProtocolGeneration::from_raw(2);
  REF_CHECK_STATUS_OK(fabric.register_component(version).status);
  TestWorker below(fabric, "worker-a", 1, 1, "1", "1");
  REF_CHECK_STATUS_CODE(below.connect(), ErrorCode::Incompatible);
  TestWorker above(fabric, "worker-b", 1, 1, "1,2", "1");
  REF_CHECK_STATUS_OK(above.connect());
  REF_CHECK_EQ(above.client().negotiated_protocol().raw(), 2ull);
}

REF_TEST(contract, a_renegotiated_protocol_is_in_effect) {
  TempDir dir("contract-renegotiate");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  TestWorker candidate(fabric, "worker-b", 1, 2, "1,2", "1,2");
  {
    // Beside a live generation-1 worker, generation 2 speaks protocol 1.
    TestWorker old_worker(fabric, "worker-a", 1, 1, "1", "1");
    REF_CHECK_STATUS_OK(old_worker.connect());
    REF_CHECK_STATUS_OK(candidate.connect());
    REF_CHECK_EQ(candidate.client().negotiated_protocol().raw(), 1ull);
  }
  LiveWorker gone;
  wait_until([&] { return !find_live(fabric, "worker-a", gone); });
  WireMessage negotiate;
  (void)negotiate.set_text(field("protocol"), "ref-wire");
  (void)negotiate.set_text(field("supported_protocols"), "1,2");
  REF_CHECK_EQ(ask(candidate.client(), MessageType::NegotiateProtocol, negotiate), std::string("OK"));
  REF_CHECK_EQ(candidate.client().negotiated_protocol().raw(), 2ull);
  REF_CHECK_EQ(query_status(candidate.client()), std::string("OK"));
}

REF_TEST(contract, a_worker_that_registers_itself_may_query) {
  TempDir dir("contract-self-registration");
  Fabric fabric(dir.file("evolution.state"));
  const auto client = client_of(fabric.port());
  HandshakeOutcome outcome;
  REF_CHECK_STATUS_OK(client->connect(handshake_of("billing", 1, "worker-b", 1, "1", "1", "billing-gen1"), outcome));
  WireMessage registration;
  (void)registration.set_text(field("component"), "billing");
  (void)registration.set_text(field("version"), "1.0.0");
  (void)registration.set_text(field("artifact"), "billing-gen1");
  (void)registration.set_u64(field("runtime_generation"), 1);
  (void)registration.set_text(field("supported_protocols"), "1");
  (void)registration.set_text(field("supported_schemas"), "1");
  REF_CHECK_EQ(ask(*client, MessageType::RegisterComponent, registration), std::string("OK"));
  REF_CHECK_EQ(query_status(*client), std::string("OK"));
}

REF_TEST(contract, a_runtime_that_cannot_read_its_state_is_not_admitted) {
  TempDir dir("contract-unreadable-state");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_declared_fleet(fabric);
  const std::string path = dir.file("worker-a.state");
  REF_CHECK_STATUS_OK(reftest::make_worker_state(path, "worker-a", 1));
  StateFile file;
  REF_CHECK_STATUS_OK(read_state_file(path, file));
  file.header.generation = SchemaGeneration::from_raw(2);
  REF_CHECK_STATUS_OK(write_state_file(path, file));
  RuntimeWorker worker(worker_config(fabric, 1, "worker-a", path));
  HandshakeOutcome outcome;
  REF_CHECK(worker.connect_and_register(outcome).is_failure());
}

// ---------------------------------------------------------------------------
// Rollout stages
// ---------------------------------------------------------------------------
REF_TEST(contract, a_plan_does_not_advance_without_its_candidate) {
  TempDir dir("contract-candidate");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  REF_CHECK_STATUS_OK(fabric.create_plan("orders", 2, "canary-a", nullptr, false).status);
  advance_to(fabric, {RolloutStage::CompatibilityProven, RolloutStage::CanaryCohort});
  REF_CHECK_STATUS_OK(
      fabric->command_request_lifecycle(fabric.op(), orders(), generation(2), LifecycleState::Failed).status);
  REF_CHECK_STATUS_CODE(fabric.advance(RolloutStage::MixedVersionCohort).status, ErrorCode::Conflict);
  REF_CHECK_EQ(fabric.plan().stage, RolloutStage::CanaryCohort);
}

REF_TEST(contract, skipped_stages_still_take_effect) {
  TempDir dir("contract-skip");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  PlanSpec spec = spec_for("plan-1", 2);
  spec.policy.require_canary = false;
  spec.policy.require_mixed_version_cohort = false;
  spec.policy.require_new_writer_barrier = false;
  spec.policy.require_old_writer_drain = false;
  REF_CHECK_STATUS_OK(fabric->command_create_plan(fabric.op(), spec).status);
  TestWorker candidate(fabric, "worker-b", 1, 2, "1,2", "1,2");
  REF_CHECK_STATUS_OK(candidate.connect());
  advance_to(fabric, {RolloutStage::CompatibilityProven, RolloutStage::OldGenerationRetirement});
  REF_CHECK(lifecycle_of(fabric, 2) == LifecycleState::Current);
  REF_CHECK(lifecycle_of(fabric, 1) == LifecycleState::Draining);
  REF_CHECK(fabric.plan().new_writer_enabled);
  REF_CHECK_EQ(fabric.plan().protocol_generation.raw(), 2ull);
}

REF_TEST(contract, the_evidence_a_plan_requires_is_checked) {
  TempDir dir("contract-evidence");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  CompatibilityEdge synthetic = reftest::make_edge(1, 2, "mixed-version");
  for (auto& aspect : synthetic.aspects) aspect.provenance = EvidenceClass::Synthetic;
  REF_CHECK_STATUS_OK(fabric->command_publish_compatibility(fabric.op(), synthetic).status);
  PlanSpec spec = spec_for("plan-1", 2);
  RequiredEvidence real;
  real.minimum_provenance = EvidenceClass::Real;
  spec.required_evidence.push_back(real);
  REF_CHECK_STATUS_OK(fabric->command_create_plan(fabric.op(), spec).status);
  REF_CHECK_STATUS_CODE(fabric.advance(RolloutStage::CompatibilityProven).status, ErrorCode::StaleEvidence);
  REF_CHECK_STATUS_OK(fabric.publish_edge(1, 2).status);
  REF_CHECK_STATUS_OK(
      fabric->command_rebind_plan(fabric.op(), plan_id(), EvolutionPlanGeneration::unset()).status);
  REF_CHECK_STATUS_OK(fabric.advance(RolloutStage::CompatibilityProven).status);
}

REF_TEST(contract, a_plan_is_stale_after_a_coordinator_restart) {
  TempDir dir("contract-restart");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  REF_CHECK_STATUS_OK(fabric.create_plan("orders", 2, "canary-a", nullptr, false).status);
  fabric.restart();
  REF_CHECK_STATUS_CODE(fabric.advance(RolloutStage::CompatibilityProven).status, ErrorCode::StaleEpoch);
  REF_CHECK_STATUS_OK(
      fabric->command_rebind_plan(fabric.op(), plan_id(), EvolutionPlanGeneration::unset()).status);
  REF_CHECK_STATUS_OK(fabric.advance(RolloutStage::CompatibilityProven).status);
}

REF_TEST(contract, a_generated_plan_identity_is_a_free_one) {
  TempDir dir("contract-plan-id");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  REF_CHECK_STATUS_OK(fabric->command_create_plan(fabric.op(), spec_for("plan-2", 2)).status);
  REF_CHECK_STATUS_OK(fabric->command_supersede_plan(fabric.op(), plan_id("plan-2")).status);
  REF_CHECK_STATUS_OK(fabric.register_component(reftest::make_component("orders", 3, "1", "1",
                                                                        LifecycleState::Registered))
                          .status);
  REF_CHECK_STATUS_OK(fabric.publish_edge(1, 3).status);
  PlanSpec unnamed = spec_for("plan-2", 3);
  unnamed.id = EvolutionPlanId{};
  REF_CHECK_STATUS_OK(fabric->command_create_plan(fabric.op(), unnamed).status);
  REF_CHECK_EQ(fabric->durable_state_copy().plans.size(), 2u);
}

REF_TEST(contract, retirement_has_no_side_door) {
  TempDir dir("contract-retire");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  TestWorker live(fabric, "worker-a", 1, 1, "1", "1");
  REF_CHECK_STATUS_OK(live.connect());
  for (const LifecycleState next : {LifecycleState::Draining, LifecycleState::RetirementPending}) {
    REF_CHECK_STATUS_OK(fabric->command_request_lifecycle(fabric.op(), orders(), generation(1), next).status);
  }
  REF_CHECK_STATUS_CODE(
      fabric->command_request_lifecycle(fabric.op(), orders(), generation(1), LifecycleState::Retired).status,
      ErrorCode::Conflict);
  REF_CHECK(lifecycle_of(fabric, 1) == LifecycleState::RetirementPending);
}

REF_TEST(contract, a_registration_cannot_take_the_capability_generation_back) {
  TempDir dir("contract-capability");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  REF_CHECK_STATUS_OK(fabric->command_publish_capability(fabric.op(), orders(), generation(1),
                                                         CapabilityGeneration::from_raw(7), {})
                          .status);
  REF_CHECK_STATUS_CODE(fabric.register_component(reftest::make_component("orders", 1, "1", "1", LifecycleState::Current,
                                                                          {}, {}, "refworker-gen1"))
                            .status,
                        ErrorCode::StaleGeneration);
}

// ---------------------------------------------------------------------------
// Migration and rollback
// ---------------------------------------------------------------------------
namespace {

// A plan at the migration barrier whose migration has been dispatched to
// generation-2 worker "worker-b", boot 1.
void dispatch_migration(Fabric& fabric, TestWorker& candidate, std::uint64_t source, std::uint64_t target) {
  PlanSpec spec = spec_for("plan-1", 2);
  bind_migration(spec, source, target);
  REF_CHECK_STATUS_OK(fabric->command_create_plan(fabric.op(), spec).status);
  advance_to(fabric, {RolloutStage::CompatibilityProven, RolloutStage::CanaryCohort,
                      RolloutStage::MixedVersionCohort, RolloutStage::MigrationBarrier});
  REF_CHECK_STATUS_OK(candidate.connect());
  REF_CHECK_STATUS_OK(fabric->command_request_migration(fabric.op(), plan_id()).status);
}

Status complete_migration(TestWorker& worker, MigrationOutcome outcome) {
  return worker.complete(plan_id(), RolloutStageId::from_valid("migration"), StageGeneration::unset(), outcome);
}

}  // namespace

REF_TEST(contract, an_irreversible_migration_crosses_the_barrier_whatever_it_is_called) {
  TempDir dir("contract-barrier");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  TestWorker candidate(fabric, "worker-b", 1, 2, "1,2", "1,2");
  dispatch_migration(fabric, candidate, 2, 3);
  REF_CHECK_STATUS_OK(complete_migration(candidate, MigrationOutcome::Committed));
  REF_CHECK(fabric.plan().rollback_barrier_crossed);
  const DurableState state = fabric->durable_state_copy();
  REF_CHECK(state.migrations.size() == 1u && state.migrations.front().irreversible);
}

REF_TEST(contract, an_irreversible_migration_does_not_block_retirement) {
  TempDir dir("contract-retire-irreversible");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  TestWorker candidate(fabric, "worker-b", 1, 2, "1,2", "1,2");
  dispatch_migration(fabric, candidate, 2, 3);
  REF_CHECK_STATUS_OK(complete_migration(candidate, MigrationOutcome::Irreversible));
  advance_to(fabric, {RolloutStage::NewWriterEnabled, RolloutStage::OldWriterDrain, RolloutStage::FullPromotion});
  REF_CHECK_STATUS_OK(fabric->command_request_retirement(fabric.op(), orders(), generation(1)).status);
}

REF_TEST(contract, a_failed_migration_does_not_complete_the_stage) {
  TempDir dir("contract-failed-migration");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  TestWorker candidate(fabric, "worker-b", 1, 2, "1,2", "1,2");
  dispatch_migration(fabric, candidate, 1, 2);
  REF_CHECK_STATUS_OK(complete_migration(candidate, MigrationOutcome::Failed));
  REF_CHECK(!fabric.plan().history.back().completed);
  REF_CHECK(fabric->durable_state_copy().migrations.empty());
}

REF_TEST(contract, a_migration_in_flight_is_resolved_after_a_coordinator_restart) {
  TempDir dir("contract-ledger");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  {
    TestWorker candidate(fabric, "worker-b", 1, 2, "1,2", "1,2");
    dispatch_migration(fabric, candidate, 1, 2);
    fabric.restart();
  }
  TestWorker replacement(fabric, "worker-b", 2, 2, "1,2", "1,2");
  REF_CHECK_STATUS_OK(replacement.connect());
  REF_CHECK_EQ(report_state(replacement.client(), 2), std::string("OK"));
  const DurableState state = fabric->durable_state_copy();
  REF_CHECK_EQ(state.migrations.size(), 1u);
  REF_CHECK(!state.migrations.empty() && state.migrations.front().outcome == MigrationOutcome::RollbackAvailable);
  REF_CHECK_EQ(report_state(replacement.client(), 2), std::string("OK"));
  REF_CHECK_EQ(fabric->durable_state_copy().migrations.size(), 1u);  // exactly once
}

REF_TEST(contract, a_migration_that_was_not_carried_out_can_be_dispatched_again) {
  TempDir dir("contract-abandoned");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  TestWorker candidate(fabric, "worker-b", 1, 2, "1,2", "1,2");
  dispatch_migration(fabric, candidate, 1, 2);
  // The same incarnation may still carry it out.
  REF_CHECK_STATUS_CODE(fabric->command_request_migration(fabric.op(), plan_id()).status, ErrorCode::Conflict);
  TestWorker replacement(fabric, "worker-b", 2, 2, "1,2", "1,2");
  REF_CHECK_STATUS_OK(replacement.connect());
  REF_CHECK_EQ(report_state(replacement.client(), 1), std::string("OK"));
  REF_CHECK_STATUS_OK(fabric->command_request_migration(fabric.op(), plan_id()).status);
  REF_CHECK_STATUS_OK(complete_migration(replacement, MigrationOutcome::RollbackAvailable));
}

REF_TEST(contract, a_superseded_plan_accepts_no_reconciled_completion) {
  TempDir dir("contract-superseded");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  TestWorker candidate(fabric, "worker-b", 1, 2, "1,2", "1,2");
  dispatch_migration(fabric, candidate, 1, 2);
  REF_CHECK_STATUS_OK(fabric->command_supersede_plan(fabric.op(), plan_id()).status);
  TestWorker replacement(fabric, "worker-b", 2, 2, "1,2", "1,2");
  REF_CHECK_STATUS_OK(replacement.connect());
  REF_CHECK_EQ(report_state(replacement.client(), 2), std::string("OK"));
  REF_CHECK(fabric->durable_state_copy().migrations.empty());
}

REF_TEST(contract, a_migration_is_dispatched_in_the_protocol_of_the_session) {
  TempDir dir("contract-dispatch");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_declared_fleet(fabric);
  PlanSpec spec = spec_for("plan-1", 2);
  bind_migration(spec, 1, 2);
  REF_CHECK_STATUS_OK(fabric->command_create_plan(fabric.op(), spec).status);
  advance_to(fabric, {RolloutStage::CompatibilityProven, RolloutStage::CanaryCohort, RolloutStage::MixedVersionCohort});
  ServingWorker worker(worker_config(fabric, 2, "worker-b", dir.file("worker-b.state")));
  // The plan moves to protocol 2 here; the session was negotiated at protocol 1.
  REF_CHECK_STATUS_OK(fabric.advance(RolloutStage::NewWriterEnabled).status);
  REF_CHECK_STATUS_OK(fabric->command_request_migration(fabric.op(), plan_id()).status);
  wait_until([&] { return !fabric->durable_state_copy().migrations.empty(); });
  worker.join(fabric);
  REF_CHECK_EQ(worker.schema(), 2ull);
}

REF_TEST(contract, a_rollback_takes_the_migrated_state_back) {
  TempDir dir("contract-rollback-state");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_declared_fleet(fabric);
  PlanSpec spec = spec_for("plan-1", 2);
  bind_migration(spec, 1, 2);
  REF_CHECK_STATUS_OK(fabric->command_create_plan(fabric.op(), spec).status);
  advance_to(fabric, {RolloutStage::CompatibilityProven, RolloutStage::CanaryCohort,
                      RolloutStage::MixedVersionCohort, RolloutStage::MigrationBarrier});
  TestWorker old_worker(fabric, "worker-a", 1, 1, "1", "1");
  REF_CHECK_STATUS_OK(old_worker.connect());
  ServingWorker worker(worker_config(fabric, 2, "worker-b", dir.file("worker-b.state")));
  REF_CHECK_STATUS_OK(fabric->command_request_migration(fabric.op(), plan_id()).status);
  wait_until([&] { return !fabric->durable_state_copy().migrations.empty(); });
  REF_CHECK_EQ(worker.schema(), 2ull);
  REF_CHECK_STATUS_OK(fabric->command_request_rollback(fabric.op(), plan_id()).status);
  wait_until([&] { return worker.schema() == 1ull; });
  worker.join(fabric);
}

REF_TEST(contract, a_finished_plan_is_not_rolled_back_under_a_later_one) {
  TempDir dir("contract-later-plan");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  REF_CHECK_STATUS_OK(fabric.publish_edge(2, 1, "compatible").status);
  REF_CHECK_STATUS_OK(fabric.create_plan("orders", 2, "canary-a", nullptr, false).status);
  TestWorker candidate(fabric, "worker-b", 1, 2, "1,2", "1,2");
  REF_CHECK_STATUS_OK(candidate.connect());
  advance_to(fabric, {RolloutStage::CompatibilityProven, RolloutStage::CanaryCohort, RolloutStage::MixedVersionCohort,
                      RolloutStage::NewWriterEnabled, RolloutStage::OldWriterDrain, RolloutStage::FullPromotion});
  REF_CHECK_STATUS_OK(fabric.register_component(reftest::make_component("orders", 3, "1,2", "1,2",
                                                                        LifecycleState::Registered))
                          .status);
  REF_CHECK_STATUS_OK(fabric.publish_edge(2, 3).status);
  REF_CHECK_STATUS_OK(fabric->command_create_plan(fabric.op(), spec_for("plan-2", 3)).status);
  TestWorker old_worker(fabric, "worker-a", 1, 1, "1", "1");
  REF_CHECK_STATUS_OK(old_worker.connect());
  REF_CHECK_STATUS_CODE(fabric->command_request_rollback(fabric.op(), plan_id()).status, ErrorCode::StalePlan);
  REF_CHECK(lifecycle_of(fabric, 2) == LifecycleState::Current);
}

REF_TEST(contract, a_committed_rollback_is_recorded_in_a_full_history) {
  TempDir dir("contract-rollback-history");
  const std::string path = dir.file("evolution.state");
  {
    DurableState state;
    {
      Fabric seed(path);
      bootstrap_fleet(seed);
      REF_CHECK_STATUS_OK(seed.create_plan("orders", 2, "canary-a", nullptr, false).status);
      advance_to(seed, {RolloutStage::CompatibilityProven, RolloutStage::CanaryCohort});
      state = seed->durable_state_copy();
    }
    RollbackRecord refused;
    refused.id = RollbackId::from_valid("rollback-1");
    refused.component = orders();
    refused.from_generation = generation(2);
    refused.to_generation = generation(1);
    refused.plan = plan_id();
    refused.outcome = RollbackOutcome::RevalidationRequired;
    state.rollbacks.assign(limits::kRollbackRecords, refused);
    std::string bytes;
    REF_CHECK_STATUS_OK(DurableStore::encode(state, bytes));
    REF_CHECK_STATUS_OK(write_file_atomic(path, bytes));
  }
  Fabric fabric(path);
  TestWorker old_worker(fabric, "worker-a", 1, 1, "1", "1");
  REF_CHECK_STATUS_OK(old_worker.connect());
  REF_CHECK_STATUS_OK(fabric->command_request_rollback(fabric.op(), plan_id()).status);
  const DurableState state = fabric->durable_state_copy();
  REF_CHECK_EQ(state.rollbacks.size(), limits::kRollbackRecords);
  REF_CHECK(!state.rollbacks.empty() && state.rollbacks.back().outcome == RollbackOutcome::Committed);
}

// ---------------------------------------------------------------------------
// Workers, sessions and recovery
// ---------------------------------------------------------------------------
REF_TEST(contract, a_worker_connected_before_the_plan_completes_its_drain) {
  TempDir dir("contract-early-worker");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_declared_fleet(fabric);
  ServingWorker worker(worker_config(fabric, 1, "worker-a", dir.file("worker-a.state")));
  REF_CHECK_STATUS_OK(fabric.create_plan("orders", 2, "canary-a", nullptr, false).status);
  REF_CHECK_STATUS_OK(fabric->command_request_drain(fabric.op(), orders(), generation(1)).status);
  const auto drained = [&] {
    const DurableState state = fabric->durable_state_copy();
    const auto record = state.workers.find(WorkerId::from_valid("worker-a"));
    return record != state.workers.end() && record->second.drained;
  };
  wait_until(drained);
  worker.join(fabric);
}

REF_TEST(contract, a_completed_drain_survives_a_coordinator_restart) {
  TempDir dir("contract-drained");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  REF_CHECK_STATUS_OK(fabric.create_plan("orders", 2, "canary-a", nullptr, false).status);
  TestWorker old_worker(fabric, "worker-a", 1, 1, "1", "1");
  REF_CHECK_STATUS_OK(old_worker.connect());
  drain_old_worker(fabric, old_worker);
  fabric.restart();
  const DurableState state = fabric->durable_state_copy();
  const auto record = state.workers.find(WorkerId::from_valid("worker-a"));
  REF_CHECK(record != state.workers.end() && record->second.drained);
}

REF_TEST(contract, a_refused_handshake_leaves_the_live_incarnation_alone) {
  TempDir dir("contract-refused-handshake");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  TestWorker current(fabric, "worker-a", 1, 1, "1", "1");
  REF_CHECK_STATUS_OK(current.connect());
  fabric->set_fail_persistence(true);
  TestWorker replacement(fabric, "worker-a", 2, 1, "1", "1");
  REF_CHECK(replacement.connect().is_failure());
  fabric->set_fail_persistence(false);
  LiveWorker live;
  REF_CHECK(find_live(fabric, "worker-a", live) && live.boot.raw() == 1ull);
  REF_CHECK_EQ(query_status(current.client()), std::string("OK"));
}

REF_TEST(contract, a_worker_that_has_gone_is_not_live_without_new_traffic) {
  TempDir dir("contract-reap");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  {
    TestWorker worker(fabric, "worker-a", 1, 1, "1", "1");
    REF_CHECK_STATUS_OK(worker.connect());
    REF_CHECK_EQ(fabric->live_workers().size(), 1u);
  }
  wait_until([&] { return fabric->live_workers().empty(); });
}

REF_TEST(contract, commands_and_new_connections_do_not_block_each_other) {
  TempDir dir("contract-lock-order");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  std::atomic<bool> stop{false};
  std::atomic<int> refused{0};
  std::vector<std::thread> commands;
  for (int i = 0; i < 3; ++i) {
    // A refused command derives the authority of every session again.
    commands.emplace_back([&fabric, &stop, &refused] {
      while (!stop.load()) {
        (void)fabric->command_rebind_plan(fabric.op(), plan_id("none"), EvolutionPlanGeneration::unset());
        ++refused;
        std::this_thread::yield();
      }
    });
  }
  wait_until([&] { return refused.load() > 0; });
  // Few and kept open: every closed connection occupies a port for minutes.
  std::vector<TcpConnection> connections(64);
  for (TcpConnection& connection : connections) {
    REF_CHECK_STATUS_OK(connect_tcp(connection, "127.0.0.1", fabric.port()));
  }
  // All of them were accepted once the next one is served.
  TestWorker last(fabric, "worker-a", 1, 1, "1", "1");
  REF_CHECK_STATUS_OK(last.connect());
  stop = true;
  for (auto& thread : commands) thread.join();
}

REF_TEST(contract, a_start_on_a_taken_port_leaves_the_state_alone) {
  TempDir dir("contract-port");
  const std::string path = dir.file("evolution.state");
  { Fabric seed(path); }
  DurableState before;
  REF_CHECK_STATUS_OK(DurableStore(path).load(before));
  EvolutionCoordinator running(CoordinatorConfig{});
  REF_CHECK_STATUS_OK(running.start());
  CoordinatorConfig config;
  config.port = running.port();
  config.state_path = path;
  EvolutionCoordinator second(config);
  REF_CHECK(second.start().is_failure());
  second.stop();
  DurableState after;
  REF_CHECK_STATUS_OK(DurableStore(path).load(after));
  REF_CHECK_EQ(after.coordinator_epoch.raw(), before.coordinator_epoch.raw());
}

REF_TEST(contract, a_coordinator_serves_again_after_a_stop) {
  EvolutionCoordinator coordinator(CoordinatorConfig{});
  REF_CHECK_STATUS_OK(coordinator.start());
  const CoordinatorEpoch first = coordinator.coordinator_epoch();
  coordinator.stop();
  REF_CHECK_STATUS_OK(coordinator.start());
  REF_CHECK(coordinator.coordinator_epoch() > first);
  HandshakeOutcome outcome;
  const auto client = client_of(coordinator.port());
  REF_CHECK_STATUS_OK(client->connect(handshake_of("orders", 1, "worker-a", 1, "1", "1", "g1"), outcome));
  client->close();
  coordinator.stop();
}

REF_TEST(contract, a_coordinator_request_is_not_taken_for_a_response) {
  TcpListener listener;
  REF_CHECK_STATUS_OK(listener.open("127.0.0.1", 0));
  std::thread coordinator([&listener] {
    TcpConnection connection;
    Frame request;
    if (listener.accept(connection).is_failure() || recv_frame(connection, request).is_failure()) return;
    WireMessage body;
    (void)body.set_text(field("status"), "OK");
    (void)body.set_text(field("operation_class"), "READ_ONLY");
    (void)body.set_u64(field("negotiated_protocol"), 1);
    Frame ack;
    ack.header.type = MessageType::HelloAck;
    ack.header.flags = kFrameFlagResponse;
    ack.payload = body.encode();
    if (send_frame(connection, ack).is_failure() || recv_frame(connection, request).is_failure()) return;
    // A drain request was on its way when the query arrived.
    Frame drain;
    drain.header.type = MessageType::RequestDrain;
    drain.payload = WireMessage{}.encode();
    Frame answer = ack;
    answer.header.type = MessageType::QueryStateAck;
    if (send_frame(connection, drain).is_ok()) (void)send_frame(connection, answer);
  });
  {
    const auto client = client_of(listener.port());
    HandshakeOutcome outcome;
    REF_CHECK_STATUS_OK(client->connect(handshake_of("orders", 1, "worker-a", 1, "1", "1", "g1"), outcome));
    Frame response;
    WireMessage body;
    WireMessage query;
    (void)query.set_text(field("query"), "epochs");
    REF_CHECK_STATUS_OK(client->request(MessageType::QueryState, query, response, body));
    REF_CHECK(response.header.type == MessageType::QueryStateAck);
  }
  coordinator.join();
}

// ---------------------------------------------------------------------------
// Requests on the wire
// ---------------------------------------------------------------------------
REF_TEST(contract, a_registration_that_cannot_be_read_is_refused_as_a_whole) {
  TempDir dir("contract-malformed");
  Fabric fabric(dir.file("evolution.state"));
  const auto client = operator_client(fabric);
  const auto registration = [](const char* protocols, const char* lifecycle) {
    WireMessage message;
    (void)message.set_text(field("component"), "billing");
    (void)message.set_text(field("version"), "1.0.0");
    (void)message.set_u64(field("runtime_generation"), 1);
    (void)message.set_text(field("supported_protocols"), protocols);
    (void)message.set_text(field("supported_schemas"), "1");
    (void)message.set_text(field("lifecycle"), lifecycle);
    return message;
  };
  REF_CHECK_EQ(ask(*client, MessageType::RegisterComponent, registration("1,x", "CURRENT")),
               std::string("INVALID_ARGUMENT"));
  REF_CHECK_EQ(ask(*client, MessageType::RegisterComponent, registration("1", "CURENT")),
               std::string("INVALID_ARGUMENT"));
  REF_CHECK_EQ(fabric->durable_state_copy().components.version_count(), 0u);
  REF_CHECK_EQ(ask(*client, MessageType::RegisterComponent, registration("1", "CURRENT")), std::string("OK"));
}

REF_TEST(contract, published_evidence_keeps_its_provenance) {
  TempDir dir("contract-provenance");
  Fabric fabric(dir.file("evolution.state"));
  const auto client = operator_client(fabric);
  const CompatibilityEdge edge = reftest::make_edge(1, 2, "compatible");
  WireMessage message;
  (void)message.set_u64(field("from_generation"), 1);
  (void)message.set_u64(field("to_generation"), 2);
  (void)message.set_u64(field("permissions"), edge.permissions);
  (void)message.set_text(field("provenance"), "SYNTHETIC");
  for (std::size_t i = 0; i < kCompatAspectCount; ++i) {
    std::string name = "aspect_";
    for (const char c : std::string(to_string(static_cast<CompatAspect>(i)))) {
      name += c >= 'A' && c <= 'Z' ? static_cast<char>(c - 'A' + 'a') : c;
    }
    (void)message.set_text(FieldId::from_valid(name), to_string(edge.aspects[i].outcome));
  }
  REF_CHECK_EQ(ask(*client, MessageType::PublishCompatibility, message), std::string("OK"));
  const DurableState state = fabric->durable_state_copy();
  const CompatibilityEdge* stored = state.matrix.find(generation(1), generation(2));
  REF_CHECK(stored != nullptr && stored->aspects[0].provenance == EvidenceClass::Synthetic);
}

REF_TEST(contract, a_capability_generation_travels_as_a_number) {
  TempDir dir("contract-capability-wire");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  TestWorker worker(fabric, "worker-b", 1, 2, "1,2", "1,2");
  REF_CHECK_STATUS_OK(worker.connect());
  WireMessage message;
  (void)message.set_text(field("component"), "orders");
  (void)message.set_u64(field("runtime_generation"), 2);
  (void)message.set_u64(field("capability_generation"), 9);
  REF_CHECK_EQ(ask(worker.client(), MessageType::PublishCapability, message), std::string("OK"));
  const DurableState state = fabric->durable_state_copy();
  const RuntimeComponentVersion* version = state.components.find(orders(), generation(2));
  REF_CHECK(version != nullptr && version->capability_generation.raw() == 9ull);
}

REF_TEST(contract, inspection_reports_what_it_was_asked_and_not_itself) {
  TempDir dir("contract-inspection");
  Fabric fabric(dir.file("evolution.state"));
  bootstrap_fleet(fabric);
  REF_CHECK_STATUS_CODE(fabric->command_query(fabric.op(), "no-such-kind").status, ErrorCode::InvalidArgument);
  const auto client = operator_client(fabric);
  WireMessage query;
  (void)query.set_text(field("query"), "reconcile");
  Frame response;
  WireMessage body;
  REF_CHECK_STATUS_OK(client->request(MessageType::QueryState, query, response, body));
  const auto json = body.document(field("json"));
  REF_CHECK(json.has_value() && json->find("CANDIDATE_STARTED_OUTSIDE_COORDINATOR") == std::string_view::npos);
}

REF_TEST(contract, a_long_fence_reason_is_kept) {
  TempDir dir("contract-reason");
  Fabric fabric(dir.file("evolution.state"));
  const std::string reason = "operator fence: " + std::string(150, 'r');
  REF_CHECK_STATUS_OK(fabric->command_fence(fabric.op(), WorkerId::from_valid("worker-a"),
                                            WorkerBootId::from_raw(1), reason)
                          .status);
  const DurableState state = fabric->durable_state_copy();
  REF_CHECK(!state.fenced_boots.empty() &&
            state.fenced_boots.begin()->second.reason.view().rfind("operator fence:", 0) == 0);
}
