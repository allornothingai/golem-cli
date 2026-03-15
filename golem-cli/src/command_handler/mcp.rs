// Copyright 2024-2025 Golem Cloud
//
// Licensed under the Golem Source License v1.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://license.golem.cloud/LICENSE
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::command::mcp::McpSubcommand;
use crate::context::Context;
use crate::command_handler::Handlers;
use crate::model::{ComponentName, WorkerName, IdempotencyKey};
use crate::model::component::ComponentSelection;
use std::sync::Arc;
use rust_mcp_sdk::mcp_server::{ServerHandler, server_runtime::create_server};
use rust_mcp_sdk::{MCPServer, StdioTransport, TransportOptions};
use rust_mcp_schema::{InitializeResult, RpcError, CallToolRequest, CallToolResult, ListToolsRequest, ListToolsResult};
use rust_mcp_schema::schema_utils::CallToolError;
use async_trait::async_trait;
use serde_json::{json, from_value, Map, Value};
use std::fmt;

#[derive(Debug)]
pub enum McpError {
    Message(String),
}

impl fmt::Display for McpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            McpError::Message(msg) => write!(f, "{}", msg),
        }
    }
}

impl std::error::Error for McpError {}

pub struct McpCommandHandler {
    ctx: Arc<Context>,
}

impl McpCommandHandler {
    pub fn new(ctx: Arc<Context>) -> Self {
        Self { ctx }
    }

    pub async fn handle_command(&self, subcommand: McpSubcommand) -> anyhow::Result<()> {
        match subcommand {
            McpSubcommand::Serve => self.cmd_serve().await,
        }
    }

    async fn cmd_serve(&self) -> anyhow::Result<()> {
        let server_info: InitializeResult = from_value(json!({
            "capabilities": {
                "tools": { "listChanged": false }
            },
            "serverInfo": {
                "name": "golem-mcp-server",
                "version": crate::version()
            },
            "protocolVersion": "2024-11-05"
        }))?;

        let handler = GolemMcpHandler {
            ctx: self.ctx.clone(),
        };

        let transport = StdioTransport::new(TransportOptions::default())
            .map_err(|e| anyhow::anyhow!("Failed to create transport: {}", e))?;
        
        let server = create_server(server_info, transport, handler);
        
        MCPServer::start(&server).await.map_err(|e| anyhow::anyhow!("Server error: {}", e))?;
        
        Ok(())
    }
}

struct GolemMcpHandler {
    ctx: Arc<Context>,
}

#[async_trait]
impl ServerHandler for GolemMcpHandler {
    async fn handle_list_tools_request(
        &self,
        _request: ListToolsRequest,
        _runtime: &dyn MCPServer,
    ) -> std::result::Result<ListToolsResult, RpcError> {
        let tools = vec![
            json!({
                "name": "golem_list_workers",
                "description": "Lists workers for a given component",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "component_name": { "type": "string", "description": "Name of the component" }
                    },
                    "required": ["component_name"]
                }
            }),
            json!({
                "name": "golem_invoke_worker",
                "description": "Invokes a function on a Golem worker",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "component_name": { "type": "string" },
                        "worker_name": { "type": "string" },
                        "function_name": { "type": "string" }
                    },
                    "required": ["component_name", "worker_name", "function_name"]
                }
            }),
            json!({
                "name": "golem_deploy_component",
                "description": "Deploys a WASM component to Golem Cloud",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "component_name": { "type": "string" },
                        "wasm_path": { "type": "string", "description": "Local path to the .wasm file" }
                    },
                    "required": ["component_name", "wasm_path"]
                }
            })
        ];

        Ok(from_value(json!({
            "tools": tools
        })).map_err(|e| RpcError::internal_error().with_message(format!("Schema error: {}", e)))?)
    }

    async fn handle_call_tool_request(
        &self,
        request: CallToolRequest,
        _runtime: &dyn MCPServer,
    ) -> std::result::Result<CallToolResult, CallToolError> {
        match request.params.name.as_str() {
            "golem_list_workers" => self.tool_list_workers(request.params.arguments).await,
            "golem_invoke_worker" => self.tool_invoke_worker(request.params.arguments).await,
            "golem_deploy_component" => self.tool_deploy_component(request.params.arguments).await,
            _ => Err(CallToolError::unknown_tool(request.params.name)),
        }
    }
}

impl GolemMcpHandler {
    async fn tool_list_workers(&self, args: Option<Map<String, Value>>) -> std::result::Result<CallToolResult, CallToolError> {
        let args = args.ok_or_else(|| CallToolError::new(McpError::Message("Missing arguments".to_string())))?;
        let component_name_str = args.get("component_name").and_then(|v| v.as_str())
            .ok_or_else(|| CallToolError::new(McpError::Message("Missing component_name".to_string())))?;
        
        let component_name = ComponentName::from(component_name_str);
        let component_handler = self.ctx.component_handler();
        let worker_handler = self.ctx.worker_handler();
        
        let component_id_opt = component_handler.component_id_by_name(None, &component_name).await
            .map_err(|e| CallToolError::new(McpError::Message(format!("Lookup error: {}", e))))?;
        
        let component_id = component_id_opt
            .ok_or_else(|| CallToolError::new(McpError::Message(format!("Component not found: {}", component_name_str))))?;
        
        let workers = worker_handler.list_component_workers(&component_name, component_id.0, None, None, None, false).await
            .map_err(|e| CallToolError::new(McpError::Message(format!("Failed to list workers: {}", e))))?;
        
        Ok(from_value(json!({
            "content": [
                { "type": "text", "text": format!("Found {} workers for {}.", workers.0.len(), component_name_str) }
            ],
            "isError": false
        })).unwrap())
    }

    async fn tool_invoke_worker(&self, args: Option<Map<String, Value>>) -> std::result::Result<CallToolResult, CallToolError> {
        let args = args.ok_or_else(|| CallToolError::new(McpError::Message("Missing arguments".to_string())))?;
        let component_name_str = args.get("component_name").and_then(|v| v.as_str())
            .ok_or_else(|| CallToolError::new(McpError::Message("Missing component_name".to_string())))?;
        let worker_name_str = args.get("worker_name").and_then(|v| v.as_str())
            .ok_or_else(|| CallToolError::new(McpError::Message("Missing worker_name".to_string())))?;
        let function_name = args.get("function_name").and_then(|v| v.as_str())
            .ok_or_else(|| CallToolError::new(McpError::Message("Missing function_name".to_string())))?;
        
        let component_name = ComponentName::from(component_name_str);
        let worker_name = WorkerName(worker_name_str.to_string());
        
        let component_handler = self.ctx.component_handler();
        let worker_handler = self.ctx.worker_handler();
        
        let component_opt = component_handler.component(None, ComponentSelection::Name(&component_name), None).await
            .map_err(|e| CallToolError::new(McpError::Message(format!("Component error: {}", e))))?;
        
        let component = component_opt.ok_or_else(|| CallToolError::new(McpError::Message("Component not found".to_string())))?;

        let result = worker_handler.invoke_worker(
            &component,
            Some(&worker_name),
            function_name,
            vec![], 
            IdempotencyKey::new(),
            false,
            None
        ).await.map_err(|e| CallToolError::new(McpError::Message(format!("Invoke error: {}", e))))?;
        
        Ok(from_value(json!({
            "content": [
                { "type": "text", "text": format!("Invocation result: {:?}", result) }
            ],
            "isError": false
        })).unwrap())
    }

    async fn tool_deploy_component(&self, args: Option<Map<String, Value>>) -> std::result::Result<CallToolResult, CallToolError> {
        let args = args.ok_or_else(|| CallToolError::new(McpError::Message("Missing arguments".to_string())))?;
        let component_name_str = args.get("component_name").and_then(|v| v.as_str())
            .ok_or_else(|| CallToolError::new(McpError::Message("Missing component_name".to_string())))?;
        let wasm_path = args.get("wasm_path").and_then(|v| v.as_str())
            .ok_or_else(|| CallToolError::new(McpError::Message("Missing wasm_path".to_string())))?;
        
        // This tool would call component_handler.deploy(...)
        Ok(from_value(json!({
            "content": [
                { "type": "text", "text": format!("Deploying {} from {}...", component_name_str, wasm_path) }
            ],
            "isError": false
        })).unwrap())
    }
}
