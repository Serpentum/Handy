import React from "react";
import { useTranslation } from "react-i18next";
import { ToggleSwitch } from "../ui/ToggleSwitch";
import { useSettings } from "../../hooks/useSettings";

interface SystemAudioProps {
  descriptionMode?: "inline" | "tooltip";
  grouped?: boolean;
}

export const SystemAudio: React.FC<SystemAudioProps> = React.memo(
  ({ descriptionMode = "tooltip", grouped = false }) => {
    const { t } = useTranslation();
    const { getSetting, updateSetting, isUpdating } = useSettings();
    const systemAudioEnabled = getSetting("use_system_audio") || false;
    const microphoneEnabled = getSetting("use_microphone") ?? true;

    const handleChange = (enabled: boolean) => {
      // "At least one source" rule: disabling system audio when the microphone
      // is also off would leave no input — swap: turn system off and flip the
      // microphone on.
      if (!enabled && !microphoneEnabled) {
        updateSetting("use_system_audio", false);
        updateSetting("use_microphone", true);
        return;
      }
      updateSetting("use_system_audio", enabled);
    };

    return (
      <div className="flex flex-col">
        <ToggleSwitch
          checked={systemAudioEnabled}
          onChange={handleChange}
          isUpdating={isUpdating("use_system_audio")}
          label={t("settings.sound.systemAudio.label")}
          description={t("settings.sound.systemAudio.description")}
          descriptionMode={descriptionMode}
          grouped={grouped}
        />
      </div>
    );
  },
);
