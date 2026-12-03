import { describe, expect, it } from "vite-plus/test";
import { ProviderDriverKind, type ModelCapabilities } from "@t3tools/contracts";

import {
  applyPresetIdToDescriptor,
  CUSTOM_ID_VALUE,
  DESCRIPTOR_PRESETS_BY_KIND,
  descriptorFromPreset,
  resolveDescriptorPreset,
  definitionFromDraft,
  descriptorsFromCapabilities,
  draftFromDefinition,
  emptyEditorDescriptor,
  validateDraft,
  type CustomModelDraft,
} from "./customModelEditor.logic";

const draft = (overrides: Partial<CustomModelDraft>): CustomModelDraft => ({
  slug: "my-model",
  name: "",
  descriptors: [],
  ...overrides,
});

describe("customModelEditor.logic", () => {
  it("round-trips a definition through the draft, marking the current value as default", () => {
    const definition = definitionFromDraft(
      draft({
        name: " My Model ",
        descriptors: [
          {
            key: "a",
            type: "select",
            id: "reasoningEffort",
            label: "Reasoning",
            choices: [
              { key: "a1", id: "low", label: "Low", isDefault: false },
              { key: "a2", id: "high", label: "", isDefault: true },
            ],
          },
          { key: "b", type: "boolean", id: "fastMode", label: "Fast Mode", choices: [] },
        ],
      }),
    );

    expect(definition).toEqual({
      slug: "my-model",
      name: "My Model",
      capabilities: {
        optionDescriptors: [
          {
            id: "reasoningEffort",
            label: "Reasoning",
            type: "select",
            options: [
              { id: "low", label: "Low" },
              { id: "high", label: "high", isDefault: true },
            ],
            currentValue: "high",
          },
          { id: "fastMode", label: "Fast Mode", type: "boolean" },
        ],
      },
    });

    const reopened = draftFromDefinition(definition);
    expect(reopened.name).toBe("My Model");
    expect(reopened.descriptors.map((descriptor) => descriptor.id)).toEqual([
      "reasoningEffort",
      "fastMode",
    ]);
    expect(reopened.descriptors[0]!.choices.map((choice) => choice.isDefault)).toEqual([
      false,
      true,
    ]);
  });

  it("keeps OMP's reasoning role and all eight thinking choices from either preset control", () => {
    const [preset] = DESCRIPTOR_PRESETS_BY_KIND[ProviderDriverKind.make("omp")] ?? [];
    if (!preset) throw new Error("Missing OMP Thinking preset");
    const resolved = resolveDescriptorPreset(preset);
    const empty = emptyEditorDescriptor();
    const selected = applyPresetIdToDescriptor(empty, "thinking", [resolved]);
    expect(selected.key).toBe(empty.key);
    const levels = ["off", "auto", "minimal", "low", "medium", "high", "xhigh", "max"];
    for (const descriptor of [descriptorFromPreset(resolved), selected]) {
      const definition = definitionFromDraft(draft({ descriptors: [descriptor] }));
      const [saved] = definition.capabilities?.optionDescriptors ?? [];
      expect(saved).toMatchObject({ id: "thinking", type: "select", role: "reasoning" });
      expect(saved?.type === "select" && saved.options.map(({ id }) => id)).toEqual(levels);
      const [reopened] = draftFromDefinition(definition).descriptors;
      expect(reopened?.role).toBe("reasoning");
      expect(reopened?.choices.map(({ id }) => id)).toEqual(levels);
    }
  });

  it("clears a preset role when switching the Option id control back to Custom", () => {
    const [preset] = DESCRIPTOR_PRESETS_BY_KIND[ProviderDriverKind.make("omp")] ?? [];
    if (!preset) throw new Error("Missing OMP Thinking preset");
    const resolved = resolveDescriptorPreset(preset);
    const thinking = applyPresetIdToDescriptor(emptyEditorDescriptor(), "thinking", [resolved]);
    const custom = applyPresetIdToDescriptor(thinking, CUSTOM_ID_VALUE, [resolved]);
    expect(custom).toMatchObject({ id: "", role: undefined });
    const definition = definitionFromDraft(
      draft({ descriptors: [{ ...custom, id: "my-option" }] }),
    );
    const [saved] = definition.capabilities?.optionDescriptors ?? [];
    expect(saved).toMatchObject({ id: "my-option", type: "select" });
    expect(saved).not.toHaveProperty("role");
  });

  it("preserves the current choice when it differs from the built-in default", () => {
    const descriptors = descriptorsFromCapabilities(
      {
        optionDescriptors: [
          {
            id: "effort",
            label: "Reasoning",
            type: "select",
            currentValue: "high",
            options: [
              { id: "low", label: "Low", isDefault: true },
              { id: "high", label: "High" },
            ],
          },
        ],
      },
      ProviderDriverKind.make("claudeAgent"),
    );
    expect(descriptors[0]!.choices.map((choice) => choice.isDefault)).toEqual([false, true]);
    expect(
      definitionFromDraft(draft({ descriptors })).capabilities?.optionDescriptors?.[0],
    ).toMatchObject({ currentValue: "high" });
  });

  it("drops prompt-injected choices when copying a built-in's descriptors", () => {
    const [copied] = descriptorsFromCapabilities(
      {
        optionDescriptors: [
          {
            id: "effort",
            label: "Reasoning",
            type: "select",
            options: [
              { id: "high", label: "High", isDefault: true },
              { id: "ultrathink", label: "Ultrathink" },
            ],
            promptInjectedValues: ["ultrathink"],
          },
        ],
      },
      ProviderDriverKind.make("claudeAgent"),
    );
    expect(copied!.choices.map((choice) => choice.id)).toEqual(["high"]);
  });

  it("excludes Claude context choices from presets and copies without changing other providers or authored entries", () => {
    const capabilities: ModelCapabilities = {
      optionDescriptors: [
        {
          id: "contextWindow",
          label: "Context",
          type: "select",
          options: [{ id: "1m", label: "1M", isDefault: true }],
        },
        { id: "thinking", label: "Thinking", type: "boolean", currentValue: true },
      ],
    };
    const claude = ProviderDriverKind.make("claudeAgent");
    const copied = definitionFromDraft(
      draft({ descriptors: descriptorsFromCapabilities(capabilities, claude) }),
    );
    expect(copied.capabilities?.optionDescriptors).toEqual([capabilities.optionDescriptors![1]]);
    const presets = definitionFromDraft(
      draft({
        descriptors: (DESCRIPTOR_PRESETS_BY_KIND[claude] ?? []).map((preset) =>
          descriptorFromPreset(resolveDescriptorPreset(preset)),
        ),
      }),
    );
    expect(
      presets.capabilities?.optionDescriptors?.some((option) => option.id === "contextWindow"),
    ).toBe(false);
    const cursorCopy = descriptorsFromCapabilities(capabilities, ProviderDriverKind.make("cursor"));
    expect(cursorCopy.map((option) => option.id)).toEqual(["contextWindow", "thinking"]);
    const authored = { slug: "custom", name: "Custom", capabilities };
    expect(
      definitionFromDraft(draftFromDefinition(authored)).capabilities?.optionDescriptors?.[0],
    ).toMatchObject(capabilities.optionDescriptors![0]!);
  });

  it("rejects duplicate ids, blank ids, and selects without choices", () => {
    const select = (id: string, choices: Array<{ id: string }>) => ({
      key: id,
      type: "select" as const,
      id,
      label: "Label",
      choices: choices.map((choice) => ({
        key: choice.id,
        label: "",
        isDefault: false,
        ...choice,
      })),
    });

    expect(validateDraft(draft({ descriptors: [select("", [{ id: "a" }])] }))).toBe(
      "Option 1 needs an id.",
    );
    expect(
      validateDraft(
        draft({ descriptors: [select("effort", [{ id: "a" }]), select("effort", [{ id: "b" }])] }),
      ),
    ).toBe('Option 2: id "effort" is used twice.');
    expect(validateDraft(draft({ descriptors: [select("effort", [])] }))).toBe(
      "Option 1 needs at least one choice.",
    );
    expect(
      validateDraft(draft({ descriptors: [select("effort", [{ id: "a" }, { id: "a" }])] })),
    ).toBe('Option 1: choice "a" is used twice.');
    expect(validateDraft(draft({ descriptors: [select("effort", [{ id: "a" }])] }))).toBeNull();
  });
});
