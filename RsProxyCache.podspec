Pod::Spec.new do |s|
  s.name             = 'RsProxyCache'
  s.version          = '0.1.1'
  s.summary          = 'Rust HTTP media playback proxy and byte-range disk cache SDK.'
  s.description      = <<-DESC
    Embedded HTTP proxy and persistent byte-range cache for MP4 and HLS VOD playback,
    built with Rust and exposed through a dynamic framework for iOS.
  DESC

  s.homepage         = 'https://github.com/gavinliu/RsProxyCache'
  s.author           = { 'RsProxyCache' => 'sdzwb89@163.com' }
  s.source           = {
    :http => "https://github.com/gavinliu/RsProxyCache/releases/download/v#{s.version}/RsProxyCache-#{s.version}.zip"
  }

  s.ios.deployment_target = '15.0'
  s.swift_version         = '5.0'
  s.source_files          = 'sdk/ios/Sources/**/*.swift'

  # Regenerate the bundled Core with `sh sdk/ios/build.sh`.
  core = 'sdk/ios/RsProxyCacheCore.xcframework'
  s.preserve_paths = "#{core}/**/*"
  s.pod_target_xcconfig = {
    'BUILD_LIBRARY_FOR_DISTRIBUTION' => 'YES',
    'FRAMEWORK_SEARCH_PATHS[sdk=iphoneos*]' => "$(inherited) \"$(PODS_TARGET_SRCROOT)/#{core}/ios-arm64\"",
    'FRAMEWORK_SEARCH_PATHS[sdk=iphonesimulator*]' => "$(inherited) \"$(PODS_TARGET_SRCROOT)/#{core}/ios-arm64_x86_64-simulator\"",
    'OTHER_LDFLAGS' => '$(inherited) -framework "RsProxyCacheCore"'
  }
  s.frameworks          = 'Security', 'CoreFoundation', 'UIKit'
end
