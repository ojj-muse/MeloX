import SwiftUI

/// Muse 同步设置：播放埋点、听歌快照上行、专用歌单任务下行。
/// 默认关闭；填 endpoint + token 并打开开关后才启用。
struct SyncSettingsView: View {
    @Environment(SyncSettings.self) private var syncSettings
    @Environment(SyncCoordinator.self) private var coordinator

    @State private var endpointText = ""
    @State private var tokenText = ""
    @State private var playlistIDText = ""

    var body: some View {
        Form {
            Section {
                Toggle("启用 Muse 同步", isOn: enabledBinding)
                Text(
                    "开启后，本机播放事件（起播/暂停/跳歌/听完与实际收听秒数）、"
                        + "每日推荐、红心、最近播放、听歌排行会同步到你填写的接收端；"
                        + "接收端只能往下方配置的专用歌单加减歌。"
                        + "网易云登录凭据不会离开手机。"
                )
                .font(.footnote)
                .foregroundStyle(.secondary)
            }

            Section("接收端") {
                TextField(
                    "Endpoint（如 https://sync.example.com）",
                    text: $endpointText
                )
                .textInputAutocapitalization(.never)
                .autocorrectionDisabled()
                .keyboardType(.URL)
                SecureField("同步令牌 Token", text: $tokenText)
                    .textInputAutocapitalization(.never)
                    .autocorrectionDisabled()
                Button("保存接收端配置") {
                    syncSettings.endpoint = endpointText
                        .trimmingCharacters(in: .whitespacesAndNewlines)
                    syncSettings.token = tokenText
                        .trimmingCharacters(in: .whitespacesAndNewlines)
                    syncSettings.lastStatus = "配置已保存"
                }
            }

            Section("专用歌单") {
                TextField("专用歌单 ID", text: $playlistIDText)
                    .keyboardType(.numberPad)
                Button("保存歌单 ID") {
                    syncSettings.dedicatedPlaylistID =
                        Int(playlistIDText.trimmingCharacters(in: .whitespaces))
                        ?? 0
                    syncSettings.lastStatus =
                        syncSettings.dedicatedPlaylistID > 0
                        ? "专用歌单已配置"
                        : "专用歌单 ID 无效"
                }
                Text(
                    "远程任务只能修改这个歌单；未配置时所有歌单任务都会被拒绝。"
                        + "歌单 ID 可在歌单分享链接里找到（id= 后面的数字）。"
                )
                .font(.footnote)
                .foregroundStyle(.secondary)
            }

            Section("状态") {
                if !syncSettings.lastStatus.isEmpty {
                    Text(syncSettings.lastStatus)
                        .font(.footnote)
                }
                Button("立即同步") {
                    coordinator.manualSync()
                }
                .disabled(!syncSettings.isActive)
            }
        }
        .navigationTitle("Muse 同步")
        .navigationBarTitleDisplayMode(.inline)
        .onAppear {
            endpointText = syncSettings.endpoint
            tokenText = syncSettings.token
            playlistIDText = syncSettings.dedicatedPlaylistID > 0
                ? String(syncSettings.dedicatedPlaylistID)
                : ""
        }
    }

    private var enabledBinding: Binding<Bool> {
        Binding(
            get: { syncSettings.isEnabled },
            set: { syncSettings.isEnabled = $0 }
        )
    }
}
