import React from "react";
import { useTranslation } from "react-i18next";
import { ToggleSwitch } from "../ui/ToggleSwitch";
import { useSettings } from "../../hooks/useSettings";

interface MicrophoneToggleProps {
  descriptionMode?: "inline" | "tooltip";
  grouped?: boolean;
}

export const MicrophoneToggle: React.FC<MicrophoneToggleProps> = React.memo(
  ({ descriptionMode = "tooltip", grouped = false }) => {
    const { t } = useTranslation();
    const { getSetting, updateSetting, isUpdating } = useSettings();
    const microphoneEnabled = getSetting("use_microphone") ?? true;
    const systemAudioEnabled = getSetting("use_system_audio") || false;

    const handleChange = (enabled: boolean) => {
      // "At least one source" rule: disabling the microphone when system audio
      // is also off would leave no input — swap: turn the mic off and flip
      // system audio on. The backend enforces this too, but mirroring the swap
      // here keeps both toggles visually consistent in a single action.
      if (!enabled && !systemAudioEnabled) {
        updateSetting("use_microphone", false);
        updateSetting("use_system_audio", true);
        return;
      }
      updateSetting("use_microphone", enabled);
    };

    return (
      <div className="flex flex-col">
        <ToggleSwitch
          checked={microphoneEnabled}
          onChange={handleChange}
          isUpdating={isUpdating("use_microphone")}
          label={t("settings.sound.microphone.label")}
          description={t("settings.sound.microphone.toggleDescription")}
          descriptionMode={descriptionMode}
          grouped={grouped}
        />
      </div>
    );
  },
);
