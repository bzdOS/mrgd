// START_AI_HEADER
// MODULE: crates/runtime/tests/all/main.rs
// PURPOSE: The one program of this package's integration tests: each file
//          beside this one is a module of it. A test that changes the process
//          (environment, global counters) runs itself alone, see
//          test_dir::alone.
// END_AI_HEADER

#[path = "../fixtures/hub_plugin/package.rs"]
mod fixture;
#[path = "../common/warm_up.rs"]
mod warm_up;
mod catalog_witness_real_bus_test;
mod embed_scale_test;
mod embed_test;
mod hub_consumer_contract_test;
mod hub_fold_random_test;
mod hub_fold_test;
mod hub_git_test;
mod hub_invite_test;
mod hub_link_test;
mod hub_peer_test;
mod hub_plugin_test;
mod hub_project_reply_test;
mod hub_project_rooms_test;
mod hub_resources_test;
mod hub_room_curation_test;
mod hub_server_replic_test;
mod hub_state_test;
mod hub_sync_loopback_test;
mod hub_sync_test;
mod hub_view_content_test;
mod hubd_bridge_test;
mod mcp_tests;
mod seam_remote_parity;
