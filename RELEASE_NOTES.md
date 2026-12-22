# MeloX Release Notes / MeloX 更新日志

## iOS + Apple Watch

### 简体中文

- 增加了播放页悬浮窗歌词按钮的显示开关，隐藏后可将投送按钮从音量条右侧移到该位置
- 增加了悬浮窗歌词背景不透明度设置，可将歌词背景调至透明，画中画窗口的实际底色取决于系统
- 增加了歌曲和专辑的 🅴 标志，方便在搜索、曲目列表和播放页区分露骨内容版本
- 修复了网易云音乐登录二维码失效的问题
- 修复了歌曲播放结束或切歌后，听歌时长未正确上报到网易云音乐的问题
- 修复了自上传且未匹配网易云曲库的网盘歌曲无法显示内嵌歌词的问题
- 修复了大歌单随机播放容易重复开场的问题。网易云歌曲按云端顺序播放，起点会避开最近听过的歌曲，收藏歌曲页也可直接随机播放
- 优化了 MelismaKit 歌词的排版和滚动效果，长按歌词可直接分享选中的句子（感谢 @kmgcc）
- iOS 默认开启 MelismaKit 歌词渲染，保留已保存的开关设置

### English

- Added an option to hide the Floating Lyrics button in the player and move AirPlay from the volume slider to its place
- Added a background opacity slider for floating lyrics. The lyrics background can be fully transparent, while the system controls the Picture in Picture window backdrop
- Added an 🅴 badge to distinguish explicit songs and albums in search results, track lists and the player
- Fixed invalid QR codes when signing in to NetEase Cloud Music
- Fixed listening time reporting to NetEase Cloud Music when a track finishes or is skipped
- Fixed missing embedded lyrics for Cloud Drive uploads without a matching NetEase catalog track
- Fixed repetitive openings when shuffling large playlists. NetEase tracks follow the cloud order, starting past recently played songs. Shuffle is also available in Liked Songs
- Improved MelismaKit lyrics layout and scrolling. Touch and hold a line to share it (thanks to @kmgcc)
- MelismaKit is now enabled by default on iOS. Your saved preference is preserved

## macOS

### 简体中文

### English
