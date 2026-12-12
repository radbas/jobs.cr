require "yaml"
require "./spec_helper"

describe Radbas::Jobs do
  it "has the version of shard.yml" do
    shard = YAML.parse(File.read("#{__DIR__}/../shard.yml"))
    Radbas::Jobs::VERSION.should eq shard["version"].as_s
  end
end
