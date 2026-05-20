<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::table('applications', function (Blueprint $table) {
            $table->boolean('git_polling_enabled')->default(false);
            $table->unsignedInteger('git_polling_interval')->default(1);
            $table->string('last_polled_commit')->nullable();
            $table->timestamp('last_polled_at')->nullable();
        });
    }

    public function down(): void
    {
        Schema::table('applications', function (Blueprint $table) {
            $table->dropColumn([
                'git_polling_enabled',
                'git_polling_interval',
                'last_polled_commit',
                'last_polled_at',
            ]);
        });
    }
};
