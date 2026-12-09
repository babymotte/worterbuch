/*
 *  Copyright (C) 2025 Michael Bachmann
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU Affero General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU Affero General Public License for more details.
 *
 *  You should have received a copy of the GNU Affero General Public License
 *  along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

use crate::error::OrchestratorResult;
use opentelemetry::{KeyValue, global, trace::TracerProvider};
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_resource_detectors::{
    HostResourceDetector, OsResourceDetector, ProcessResourceDetector,
};
use opentelemetry_sdk::{Resource, propagation::TraceContextPropagator, trace::SdkTracerProvider};
use serde::Deserialize;
use tracing::{info, level_filters::LevelFilter};
use tracing_subscriber::{
    EnvFilter, Layer, Registry, layer::SubscriberExt, util::SubscriberInitExt,
};
use worterbuch_common::logging::{self, ReloadableTargets};

/// Where to export traces to.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EndpointConfig {
    Grpc(String),
    Http(String),
}

/// Configuration of the OpenTelemetry trace export.
#[derive(Debug, Clone, PartialEq)]
pub struct TelemetryConfig {
    pub endpoint: EndpointConfig,
    /// The service name reported to the telemetry backend.
    pub app_name: String,
}

impl TelemetryConfig {
    pub fn instance_name(&self, node_id: &str) -> String {
        format!("{}/{}", self.app_name, node_id)
    }
}

/// Sets up console logging and, if configured, trace export.
pub async fn init(
    config: Option<&TelemetryConfig>,
    node_id: String,
) -> OrchestratorResult<ReloadableTargets<Registry>> {
    let (log_layer, log_handle) = logging::console_log_layer();

    let subscriber = tracing_subscriber::registry().with(log_layer);

    if let Some(config) = config {
        global::set_text_map_propagator(TraceContextPropagator::new());

        let exporter = {
            let builder = opentelemetry_otlp::SpanExporter::builder();

            match &config.endpoint {
                EndpointConfig::Grpc(endpoint) => {
                    builder.with_tonic().with_endpoint(endpoint).build()?
                }
                EndpointConfig::Http(endpoint) => {
                    builder.with_http().with_endpoint(endpoint).build()?
                }
            }
        };

        let tracer_provider = SdkTracerProvider::builder()
            .with_batch_exporter(exporter)
            .with_resource(
                Resource::builder()
                    .with_service_name(config.app_name.clone())
                    .with_detectors(&[
                        Box::new(HostResourceDetector::default()),
                        Box::new(OsResourceDetector),
                        Box::new(ProcessResourceDetector),
                    ])
                    .with_attributes(vec![KeyValue::new("instance.name", node_id.clone())])
                    .build(),
            )
            .build();

        let tracer = tracer_provider.tracer(config.instance_name(&node_id));

        global::set_tracer_provider(tracer_provider);

        let opentelemetry = tracing_opentelemetry::layer()
            .with_tracer(tracer)
            .with_filter(
                EnvFilter::builder()
                    .with_default_directive(LevelFilter::INFO.into())
                    .with_env_var("WORTERBUCH_TRACING")
                    .from_env_lossy(),
            );

        subscriber.with(opentelemetry).init();
        info!("Telemetry enabled.");
    } else {
        subscriber.init();
        info!("Telemetry disabled.");
    }

    Ok(log_handle)
}
